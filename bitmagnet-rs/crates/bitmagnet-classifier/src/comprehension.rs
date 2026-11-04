//! Linear-time `map` and `filter` comprehensions.
//!
//! cel 0.14 expands `list.map(x, f)` and `list.filter(x, p)` into a
//! comprehension whose step is `@result + [f]`. Adding to its list copies every
//! element already accumulated (`DefaultList::add` clones `self`), and the
//! interpreter copies the new accumulator again when it binds it, so a
//! comprehension over n items makes about n² element copies. `classifier.core.yml`
//! runs up to ten of them over a torrent's files: 38,101 files took 259 s to
//! classify on one core. cel-go accumulates into a mutable list, so Go has no
//! such cost.
//!
//! [`accumulate_linearly`] rewrites each such comprehension, at compile time,
//! to start from an empty [`Accumulator`], a persistent list whose clone and
//! append are O(1), and to hand back an ordinary list (`[] + @result`, one
//! copy of each element) as its result. The interpreter still evaluates the
//! range, the condition, every step and every element exactly as before, in
//! the same order and with the same errors; only the accumulator's
//! representation changes, and it never leaves the comprehension.

use std::borrow::Cow;
use std::fmt;
use std::sync::Arc;

use cel::common::ast::{
    operators, CallExpr, ComprehensionExpr, EntryExpr, Expr, IdedExpr, ListExpr, LiteralValue,
};
use cel::common::traits::{Adder, Iterable, Iterator, Sizer};
use cel::common::types::{CelInt, Type, LIST_TYPE};
use cel::common::value::Val;
use cel::ExecutionError;

/// The variable an empty [`Accumulator`] is bound to in the root scope. CEL
/// identifiers cannot contain `@`, so no expression can name or shadow it.
pub(crate) const EMPTY_ACCUMULATOR: &str = "@bitmagnet_empty_accumulator";

/// Rewrite every `map`/`filter` comprehension in `expr` to accumulate into an
/// [`Accumulator`]; returns how many were rewritten.
///
/// Only the exact shapes cel 0.14's macros produce are rewritten (see
/// [`is_list_accumulation`]); anything else, including `all`, `exists` and
/// `exists_one`, whose accumulators are scalars, is left alone.
pub(crate) fn accumulate_linearly(expr: &mut IdedExpr) -> usize {
    let mut next_id = max_id(expr) + 1;
    rewrite(expr, &mut next_id)
}

fn rewrite(expr: &mut IdedExpr, next_id: &mut u64) -> usize {
    let mut rewritten = 0;
    if let Expr::Comprehension(comprehension) = &mut expr.expr {
        if is_list_accumulation(comprehension) {
            let mut id = || {
                *next_id += 1;
                *next_id - 1
            };
            comprehension.accu_init = IdedExpr {
                id: id(),
                expr: Expr::Ident(EMPTY_ACCUMULATOR.to_owned()),
            };
            let accumulated = std::mem::take(&mut comprehension.result);
            let empty = IdedExpr {
                id: id(),
                expr: Expr::List(ListExpr::new(Vec::new())),
            };
            comprehension.result = IdedExpr {
                id: id(),
                expr: Expr::Call(CallExpr {
                    func_name: operators::ADD.to_owned(),
                    target: None,
                    args: vec![empty, accumulated],
                }),
            };
            rewritten += 1;
        }
    }
    for child in children(expr) {
        rewritten += rewrite(child, next_id);
    }
    rewritten
}

/// Whether `comprehension` is what cel 0.14's `map` (two or three arguments)
/// or `filter` macro expands to: it starts from `[]`, never stops early, and
/// each step is `@result + [x]`, or `p ? @result + [x] : @result`, with the
/// accumulator read nowhere else and returned as is.
fn is_list_accumulation(comprehension: &ComprehensionExpr) -> bool {
    let accumulator = comprehension.accu_var.as_str();
    let is_accumulator =
        |expr: &IdedExpr| matches!(&expr.expr, Expr::Ident(name) if name == accumulator);
    let is_append = |expr: &IdedExpr| {
        matches!(&expr.expr, Expr::Call(CallExpr { func_name, target: None, args })
            if func_name == operators::ADD
                && matches!(args.as_slice(), [lhs, rhs] if is_accumulator(lhs)
                    && matches!(&rhs.expr, Expr::List(list)
                        if list.elements.len() == 1 && list.optional_indices.is_empty())))
    };
    let step_appends = is_append(&comprehension.loop_step)
        || matches!(&comprehension.loop_step.expr, Expr::Call(CallExpr { func_name, target: None, args })
            if func_name == operators::CONDITIONAL
                && matches!(args.as_slice(), [_, then, otherwise]
                    if is_append(then) && is_accumulator(otherwise)));
    comprehension.iter_var2.is_none()
        && matches!(&comprehension.accu_init.expr, Expr::List(list)
            if list.elements.is_empty() && list.optional_indices.is_empty())
        && matches!(&comprehension.loop_cond.expr, Expr::Literal(LiteralValue::Boolean(value))
            if *value.inner())
        && step_appends
        && is_accumulator(&comprehension.result)
}

fn children(expr: &mut IdedExpr) -> Vec<&mut IdedExpr> {
    match &mut expr.expr {
        Expr::Call(call) => call
            .target
            .as_deref_mut()
            .into_iter()
            .chain(&mut call.args)
            .collect(),
        Expr::Comprehension(comprehension) => vec![
            &mut comprehension.iter_range,
            &mut comprehension.accu_init,
            &mut comprehension.loop_cond,
            &mut comprehension.loop_step,
            &mut comprehension.result,
        ],
        Expr::List(list) => list.elements.iter_mut().collect(),
        Expr::Map(map) => map
            .entries
            .iter_mut()
            .flat_map(|entry| entry_exprs(&mut entry.expr))
            .collect(),
        Expr::Select(select) => vec![&mut *select.operand],
        Expr::Struct(strct) => strct
            .entries
            .iter_mut()
            .flat_map(|entry| entry_exprs(&mut entry.expr))
            .collect(),
        Expr::Ident(_) | Expr::Literal(_) | Expr::Unspecified => Vec::new(),
    }
}

fn entry_exprs(entry: &mut EntryExpr) -> Vec<&mut IdedExpr> {
    match entry {
        EntryExpr::StructField(field) => vec![&mut field.value],
        EntryExpr::MapEntry(entry) => vec![&mut entry.key, &mut entry.value],
    }
}

fn max_id(expr: &mut IdedExpr) -> u64 {
    let id = expr.id;
    children(expr).into_iter().map(max_id).fold(id, u64::max)
}

/// A comprehension's list accumulator: a persistent list, so that cloning it
/// and appending to it are O(1).
///
/// Every clone shares the elements accumulated so far, and an append makes a
/// new list that shares them too, so no element is copied until the
/// comprehension's result converts the accumulator back into an ordinary list.
#[derive(Clone, Default)]
pub(crate) struct Accumulator {
    last: Option<Arc<Node>>,
    len: usize,
}

struct Node {
    value: Box<dyn Val>,
    previous: Option<Arc<Node>>,
}

impl Drop for Node {
    /// Drop the nodes this one alone holds in a loop: dropping a chain of
    /// hundreds of thousands recursively would overflow the stack.
    fn drop(&mut self) {
        let mut previous = self.previous.take();
        while let Some(node) = previous {
            previous = match Arc::into_inner(node) {
                Some(mut node) => node.previous.take(),
                None => break,
            };
        }
    }
}

impl Accumulator {
    /// The elements, first to last.
    fn values(&self) -> Vec<&dyn Val> {
        let mut values = Vec::with_capacity(self.len);
        let mut node = self.last.as_deref();
        while let Some(current) = node {
            values.push(current.value.as_ref());
            node = current.previous.as_deref();
        }
        values.reverse();
        values
    }
}

impl fmt::Debug for Accumulator {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.debug_list().entries(self.values()).finish()
    }
}

impl Val for Accumulator {
    fn get_type(&self) -> &Type {
        &LIST_TYPE
    }

    fn as_adder(&self) -> Option<&dyn Adder> {
        Some(self)
    }

    fn as_iterable(&self) -> Option<&dyn Iterable> {
        Some(self)
    }

    fn as_sizer(&self) -> Option<&dyn Sizer> {
        Some(self)
    }

    fn clone_as_boxed(&self) -> Box<dyn Val> {
        Box::new(self.clone())
    }
}

impl Adder for Accumulator {
    /// `DefaultList::add`: each of `rhs`'s elements appended as a copy, and
    /// `NoSuchOverload` when `rhs` cannot be iterated.
    fn add<'a>(&'a self, rhs: &dyn Val) -> Result<Cow<'a, dyn Val>, ExecutionError> {
        let mut rhs = rhs
            .as_iterable()
            .ok_or(ExecutionError::NoSuchOverload)?
            .iter();
        let mut list = self.clone();
        while let Some(value) = rhs.next() {
            list.last = Some(Arc::new(Node {
                value: value.clone_as_boxed(),
                previous: list.last.take(),
            }));
            list.len += 1;
        }
        Ok(Cow::<dyn Val>::Owned(Box::new(list)))
    }
}

impl Iterable for Accumulator {
    fn iter<'a>(&'a self) -> Box<dyn Iterator<'a> + 'a> {
        Box::new(Values(self.values().into_iter()))
    }
}

impl Sizer for Accumulator {
    fn size(&self) -> CelInt {
        i64::try_from(self.len)
            .expect("a list's length fits i64")
            .into()
    }
}

struct Values<'a>(std::vec::IntoIter<&'a dyn Val>);

impl<'a> Iterator<'a> for Values<'a> {
    fn next(&mut self) -> Option<&'a dyn Val> {
        self.0.next()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use cel::common::types::{CelList, ANY_TYPE};
    use cel::{Context, Program, ResolveResult, Value};

    use super::*;

    /// Comprehensions as `classifier.core.yml` writes them and in every other
    /// shape the macros make, nested, chained, and feeding the list
    /// operations; over empty lists and maps; and failing in each step.
    const EXPRESSIONS: &[&str] = &[
        "xs.map(x, x * 2)",
        "xs.map(x, x > 1, x * 10)",
        "xs.filter(x, x > 1)",
        "xs.map(x, x > 1 ? x : 0)",
        "ss.map(s, s + '!')",
        "ss.filter(s, s != 'a')",
        "empty.map(x, x)",
        "empty.filter(x, true)",
        "empty.map(x, true, x)",
        "m.map(k, k)",
        "m.filter(k, m[k] > 1)",
        "ls.map(l, l.map(x, x + 1))",
        "ls.map(l, l.filter(x, x > 1).size())",
        "xs.map(x, xs.map(y, x * y))",
        "xs.map(x, x).map(x, x + 1)",
        "xs.filter(x, x > 1).map(x, x * 3)",
        "[1, 2].map(x, [x].map(y, y))",
        "xs.map(x, x) + [9]",
        "[0] + xs.map(x, x)",
        "xs.map(x, x) + xs.filter(x, x > 2)",
        "xs.map(x, x) == [3, 1, 2]",
        "xs.map(x, x) == xs",
        "2 in xs.filter(x, x > 1)",
        "xs.map(x, x)[1]",
        "size(xs.map(x, x))",
        "xs.map(x, x).size()",
        "type(xs.map(x, x)) == list",
        "dyn(xs.map(x, x))[0]",
        "xs.map(x, x * 2).exists(x, x == 6)",
        "xs.filter(x, x > 1).all(x, x > 1)",
        "xs.exists_one(x, x == 1)",
        "xs.all(x, xs.map(y, y).size() == 3)",
        "{'a': xs.map(x, x)}.a",
        "mixed.map(x, x + 1)",
        "xs.map(x, x / 0)",
        "xs.filter(x, x)",
        "xs.map(x, nope)",
        "xs.map(x, x > 'a', x)",
        "1.map(x, x)",
        "xs.map(x, x) + 1",
    ];

    fn context() -> Context<'static> {
        let mut ctx = Context::default();
        ctx.add_variable_as_val(EMPTY_ACCUMULATOR, Box::new(Accumulator::default()));
        ctx.add_variable_from_value("xs", vec![3_i64, 1, 2]);
        ctx.add_variable_from_value("ss", vec!["b", "a", "c"]);
        ctx.add_variable_from_value("empty", Vec::<i64>::new());
        ctx.add_variable_from_value(
            "m",
            std::collections::HashMap::from([("k1".to_owned(), 1_i64), ("k2".to_owned(), 2)]),
        );
        ctx.add_variable_from_value(
            "ls",
            Value::List(Arc::new(vec![
                Value::List(Arc::new(vec![Value::Int(1), Value::Int(2)])),
                Value::List(Arc::new(vec![Value::Int(3)])),
            ])),
        );
        ctx.add_variable_from_value(
            "mixed",
            Value::List(Arc::new(vec![
                Value::Int(1),
                Value::String(Arc::new("a".to_owned())),
            ])),
        );
        ctx
    }

    /// `source` as parsed, and with its comprehensions rewritten; how many were.
    fn compile(source: &str) -> (Program, IdedExpr, usize) {
        let program = Program::compile(source).unwrap_or_else(|err| panic!("{source}: {err}"));
        let mut rewritten = program.expression().clone();
        let count = accumulate_linearly(&mut rewritten);
        (program, rewritten, count)
    }

    #[test]
    fn rewritten_comprehensions_resolve_exactly_as_cel_does() {
        let ctx = context();
        let mut rewritten_total = 0;
        for source in EXPRESSIONS {
            let (program, rewritten, count) = compile(source);
            assert_eq!(
                count,
                source.matches(".map(").count() + source.matches(".filter(").count(),
                "{source}"
            );
            rewritten_total += count;
            let want: ResolveResult = program.execute(&ctx);
            assert_eq!(Value::resolve(&rewritten, &ctx), want, "{source}");
        }
        assert!(rewritten_total > EXPRESSIONS.len());
    }

    #[test]
    fn only_the_macro_shapes_are_rewritten() {
        for source in [
            "xs.all(x, x > 0)",
            "xs.exists(x, x > 0)",
            "xs.exists_one(x, x > 0)",
            "has(m.k1)",
            "[1, 2] + [3]",
            "size(xs)",
        ] {
            let (program, rewritten, count) = compile(source);
            assert_eq!(count, 0, "{source}");
            assert_eq!(&rewritten, program.expression(), "{source}");
        }
    }

    #[test]
    fn rewritten_node_ids_stay_unique() {
        fn ids(expr: &mut IdedExpr, seen: &mut Vec<u64>) {
            seen.push(expr.id);
            for child in children(expr) {
                ids(child, seen);
            }
        }
        let (_, mut rewritten, count) = compile("ls.map(l, l.filter(x, x > 1).map(x, x))");
        assert_eq!(count, 3);
        let mut seen = Vec::new();
        ids(&mut rewritten, &mut seen);
        let total = seen.len();
        seen.sort_unstable();
        seen.dedup();
        assert_eq!(seen.len(), total);
    }

    /// A value that counts the copies made of it.
    #[derive(Debug)]
    struct Counted(Arc<AtomicUsize>);

    impl Val for Counted {
        fn get_type(&self) -> &Type {
            &ANY_TYPE
        }

        fn clone_as_boxed(&self) -> Box<dyn Val> {
            self.0.fetch_add(1, Ordering::Relaxed);
            Box::new(Counted(Arc::clone(&self.0)))
        }
    }

    /// Copies of each element `source` makes over `n` counted items.
    fn copies(source: &str, n: usize, rewrite: bool) -> usize {
        let copies = Arc::new(AtomicUsize::new(0));
        let mut ctx = context();
        ctx.add_variable_as_val("item", Box::new(Counted(Arc::clone(&copies))));
        let items = (0..n)
            .map(|_| Box::new(Counted(Arc::clone(&copies))) as Box<dyn Val>)
            .collect::<Vec<_>>();
        ctx.add_variable_as_val("items", Box::new(CelList::from(items)));
        ctx.add_variable_from_value("ints", vec![0_i64; n]);
        let (program, rewritten, _) = compile(source);
        let size = if rewrite {
            Value::resolve(&rewritten, &ctx)
        } else {
            program.execute(&ctx)
        };
        assert_eq!(size, Ok(Value::Int(i64::try_from(n).expect("n fits i64"))));
        copies.load(Ordering::Relaxed)
    }

    #[test]
    fn a_comprehension_copies_each_element_a_constant_number_of_times() {
        let n = 2_000;
        for source in [
            "ints.map(x, item).size()",
            "items.map(x, x).size()",
            "items.filter(x, true).size()",
            "items.map(x, true, x).size()",
        ] {
            let rewritten = copies(source, n, true);
            assert!(rewritten <= 5 * n, "{source}: {rewritten} copies");
            // As parsed, the accumulator is copied whole on every step.
            let parsed = copies(source, n, false);
            assert!(parsed >= n * n / 2, "{source}: {parsed} copies");
        }
    }

    #[test]
    fn a_long_accumulator_drops_without_recursing() {
        let mut ctx = Context::default();
        ctx.add_variable_as_val(EMPTY_ACCUMULATOR, Box::new(Accumulator::default()));
        ctx.add_variable_from_value("xs", vec![1_i64; 300_000]);
        let (_, rewritten, _) = compile("xs.map(x, x).size()");
        assert_eq!(Value::resolve(&rewritten, &ctx), Ok(Value::Int(300_000)));
    }
}
