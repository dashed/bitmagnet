//! Linear-time `map` and `filter` comprehensions.
//!
//! cel 0.14 expands `list.map(x, f)` and `list.filter(x, p)` into a
//! comprehension whose step is `@result + [f]`. Adding to its list copies every
//! element already accumulated (`DefaultList::add` clones `self`), and the
//! interpreter copies the new accumulator again when it binds it, so a
//! comprehension over n items makes about n² element copies. `classifier.core.yml`
//! runs up to 11 of them over a torrent's files: 38,101 files took 259 s to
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
    let step_reads_only_its_append = match appended(&comprehension.loop_step, accumulator) {
        Some(element) => !reads(element, accumulator),
        None => {
            matches!(&comprehension.loop_step.expr, Expr::Call(CallExpr { func_name, target: None, args })
            if func_name == operators::CONDITIONAL
                && matches!(args.as_slice(), [predicate, then, otherwise]
                    if is_accumulator(otherwise)
                        && !reads(predicate, accumulator)
                        && appended(then, accumulator).is_some_and(|element| !reads(element, accumulator))))
        }
    };
    comprehension.iter_var2.is_none()
        && matches!(&comprehension.accu_init.expr, Expr::List(list)
            if list.elements.is_empty() && list.optional_indices.is_empty())
        && matches!(&comprehension.loop_cond.expr, Expr::Literal(LiteralValue::Boolean(value))
            if *value.inner())
        && step_reads_only_its_append
        && is_accumulator(&comprehension.result)
}

/// The element `x` when `expr` is `accumulator + [x]`.
fn appended<'e>(expr: &'e IdedExpr, accumulator: &str) -> Option<&'e IdedExpr> {
    let Expr::Call(CallExpr {
        func_name,
        target: None,
        args,
    }) = &expr.expr
    else {
        return None;
    };
    let [lhs, rhs] = args.as_slice() else {
        return None;
    };
    match (&lhs.expr, &rhs.expr) {
        (Expr::Ident(name), Expr::List(list))
            if func_name == operators::ADD
                && name == accumulator
                && list.optional_indices.is_empty()
                && list.elements.len() == 1 =>
        {
            list.elements.first()
        }
        _ => None,
    }
}

/// Whether `expr` may read the variable `name`; a comprehension whose
/// accumulator is `name` hides it from its condition, step and result.
fn reads(expr: &IdedExpr, name: &str) -> bool {
    let entry = |entry: &EntryExpr| match entry {
        EntryExpr::StructField(field) => reads(&field.value, name),
        EntryExpr::MapEntry(entry) => reads(&entry.key, name) || reads(&entry.value, name),
    };
    match &expr.expr {
        Expr::Ident(ident) => ident == name,
        Expr::Call(call) => call
            .target
            .as_deref()
            .into_iter()
            .chain(&call.args)
            .any(|arg| reads(arg, name)),
        Expr::Comprehension(comprehension) => {
            reads(&comprehension.iter_range, name)
                || reads(&comprehension.accu_init, name)
                || (comprehension.accu_var != name
                    && [
                        &comprehension.loop_cond,
                        &comprehension.loop_step,
                        &comprehension.result,
                    ]
                    .into_iter()
                    .any(|expr| reads(expr, name)))
        }
        Expr::List(list) => list.elements.iter().any(|element| reads(element, name)),
        Expr::Map(map) => map.entries.iter().any(|item| entry(&item.expr)),
        Expr::Select(select) => reads(&select.operand, name),
        Expr::Struct(strct) => strct.entries.iter().any(|item| entry(&item.expr)),
        Expr::Literal(_) | Expr::Unspecified => false,
    }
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

/// Independent review (heavy-review-20261104): a differential fuzz of the
/// rewrite against cel's own comprehensions, adversarial edge cases, and the
/// shape check's guard on the accumulator.
#[cfg(test)]
mod review_tests {
    use std::collections::HashMap;
    use std::panic::{catch_unwind, AssertUnwindSafe};
    use std::sync::Arc;

    use cel::common::ast::{CallExpr, Expr, IdedExpr};
    use cel::{Context, Program, ResolveResult, Value};

    use super::{accumulate_linearly, Accumulator, EMPTY_ACCUMULATOR};

    /// xorshift64*, so the fuzz needs no new dev-dependency.
    struct Rng(u64);

    impl Rng {
        fn next(&mut self) -> u64 {
            let mut x = self.0;
            x ^= x >> 12;
            x ^= x << 25;
            x ^= x >> 27;
            self.0 = x;
            x.wrapping_mul(0x2545_F491_4F6C_DD1D)
        }

        fn below(&mut self, n: usize) -> usize {
            usize::try_from(self.next() % u64::try_from(n).unwrap()).unwrap()
        }
    }

    const VARS: [&str; 3] = ["x", "y", "z"];

    fn context() -> Context<'static> {
        let mut ctx = Context::default();
        ctx.add_variable_as_val(EMPTY_ACCUMULATOR, Box::new(Accumulator::default()));
        ctx.add_variable_from_value("xs", vec![3_i64, 1, 2]);
        ctx.add_variable_from_value("zs", vec![1_i64, 0, 2]);
        ctx.add_variable_from_value("ss", vec!["b", "a", "c"]);
        ctx.add_variable_from_value("empty", Vec::<i64>::new());
        ctx.add_variable_from_value(
            "m",
            HashMap::from([
                ("k1".to_owned(), 1_i64),
                ("k2".to_owned(), 2),
                ("k0".to_owned(), 0),
            ]),
        );
        ctx.add_variable_from_value(
            "ls",
            Value::List(Arc::new(vec![
                Value::List(Arc::new(vec![Value::Int(1), Value::Int(2)])),
                Value::List(Arc::new(vec![])),
                Value::List(Arc::new(vec![Value::Int(3), Value::Int(0)])),
            ])),
        );
        ctx.add_variable_from_value(
            "mixed",
            Value::List(Arc::new(vec![
                Value::Int(1),
                Value::String(Arc::new("a".to_owned())),
                Value::Float(2.5),
                Value::Bool(true),
                Value::Null,
                Value::List(Arc::new(vec![Value::Int(1)])),
            ])),
        );
        ctx
    }

    fn pick<'a>(rng: &mut Rng, scope: &[&'a str]) -> &'a str {
        scope[rng.below(scope.len())]
    }

    /// What a comprehension ranges over: the bound lists and maps, literals,
    /// things that cannot be iterated or resolved, an outer iteration
    /// variable, or another comprehension (chaining).
    fn range(rng: &mut Rng, depth: usize, scope: &[&str]) -> String {
        match rng.below(if depth == 0 { 9 } else { 11 }) {
            0 => "xs".into(),
            1 => "zs".into(),
            2 => "ss".into(),
            3 => "empty".into(),
            4 => "m".into(),
            5 => "ls".into(),
            6 => "mixed".into(),
            7 => [
                "[]",
                "[1, 2, 3]",
                "[0]",
                "nope",
                "1",
                "null",
                "'s'",
                "{'a': 1}",
            ][rng.below(8)]
            .into(),
            8 if !scope.is_empty() => pick(rng, scope).into(),
            8 => "xs".into(),
            _ => comprehension(rng, depth - 1, scope),
        }
    }

    fn element(rng: &mut Rng, depth: usize, scope: &[&str]) -> String {
        let v = pick(rng, scope);
        match rng.below(if depth == 0 { 9 } else { 12 }) {
            0 => v.into(),
            1 => format!("{v} * 2"),
            2 => format!("{v} + 1"),
            3 => format!("10 / {v}"),
            4 => format!("[{v}]"),
            5 => "'k'".into(),
            6 => format!("{v} + 'x'"),
            7 => "nope".into(),
            8 => format!("[{v}, {}]", pick(rng, scope)),
            9 => comprehension(rng, depth - 1, scope),
            10 => format!("size({})", comprehension(rng, depth - 1, scope)),
            _ => format!("({}) ? {v} : 0", predicate(rng, depth - 1, scope)),
        }
    }

    fn predicate(rng: &mut Rng, depth: usize, scope: &[&str]) -> String {
        let v = pick(rng, scope);
        match rng.below(if depth == 0 { 8 } else { 10 }) {
            0 => format!("{v} > 1"),
            1 => format!("{v} == 2"),
            2 => format!("{v} != 'a'"),
            3 => v.into(),
            4 => format!("10 / {v} > 2"),
            5 => "true".into(),
            6 => format!("{v} in [1, 'a']"),
            7 => "1".into(),
            8 => format!("size({}) > 1", comprehension(rng, depth - 1, scope)),
            _ => format!("({})", comprehension(rng, depth - 1, scope)),
        }
    }

    fn comprehension(rng: &mut Rng, depth: usize, scope: &[&str]) -> String {
        let target = range(rng, depth, scope);
        let var = VARS[rng.below(VARS.len())];
        let mut inner = scope.to_vec();
        if !inner.contains(&var) {
            inner.push(var);
        }
        match rng.below(6) {
            0 => format!("{target}.map({var}, {})", element(rng, depth, &inner)),
            1 => format!(
                "{target}.map({var}, {}, {})",
                predicate(rng, depth, &inner),
                element(rng, depth, &inner)
            ),
            2 => format!("{target}.filter({var}, {})", predicate(rng, depth, &inner)),
            3 => format!("{target}.all({var}, {})", predicate(rng, depth, &inner)),
            4 => format!("{target}.exists({var}, {})", predicate(rng, depth, &inner)),
            _ => format!(
                "{target}.exists_one({var}, {})",
                predicate(rng, depth, &inner)
            ),
        }
    }

    fn top(rng: &mut Rng) -> String {
        let c = comprehension(rng, 2, &[]);
        match rng.below(11) {
            0 | 1 => c,
            2 => format!("{c}.size()"),
            3 => format!("{c} == {}", comprehension(rng, 2, &[])),
            4 => format!("{c} + [9]"),
            5 => format!("[0] + {c}"),
            6 => format!("{c}[1]"),
            7 => format!("2 in {c}"),
            8 => format!("dyn({c})"),
            9 => format!("type({c}) == list"),
            _ => format!("{c} != []"),
        }
    }

    /// A resolution, or `Err(())` when it panicked.
    type Outcome = Result<ResolveResult, ()>;

    /// Both resolutions, with a panic in either recorded rather than raised.
    fn both(source: &str, ctx: &Context<'_>) -> Option<(usize, Outcome, Outcome)> {
        let program = Program::compile(source).ok()?;
        let mut rewritten = program.expression().clone();
        let count = accumulate_linearly(&mut rewritten);
        let parsed = catch_unwind(AssertUnwindSafe(|| program.execute(ctx))).map_err(|_| ());
        let linear =
            catch_unwind(AssertUnwindSafe(|| Value::resolve(&rewritten, ctx))).map_err(|_| ());
        Some((count, parsed, linear))
    }

    /// `iterations` fuzzed expressions resolve exactly as cel does.
    fn fuzz(iterations: usize) {
        let ctx = context();
        let mut rng = Rng(0x2026_1104_dead_beef);
        let (mut compared, mut rewritten, mut ok, mut panics) = (0, 0, 0, 0);
        for _ in 0..iterations {
            let source = top(&mut rng);
            let Some((count, parsed, linear)) = both(&source, &ctx) else {
                continue;
            };
            assert_eq!(
                count,
                source.matches(".map(").count() + source.matches(".filter(").count(),
                "{source}"
            );
            assert_eq!(parsed, linear, "{source}");
            compared += 1;
            rewritten += count;
            ok += usize::from(matches!(parsed, Ok(Ok(_))));
            panics += usize::from(parsed.is_err());
        }
        eprintln!("fuzz: compared={compared} rewritten={rewritten} ok={ok} panics={panics}");
        assert!(compared > iterations * 3 / 4 && rewritten > compared / 2 && ok > compared / 10);
    }

    #[test]
    fn fuzzed_comprehensions_resolve_exactly_as_cel_does() {
        fuzz(5_000);
    }

    #[test]
    #[ignore = "200,000 expressions, 10-16 s in release; run with --release --ignored --nocapture"]
    fn fuzzed_comprehensions_resolve_exactly_as_cel_does_at_length() {
        fuzz(200_000);
    }

    /// Shadowing, errors and their precedence, non-bool predicates, and
    /// what cannot be iterated.
    #[test]
    fn adversarial_edges_resolve_exactly_as_cel_does() {
        let ctx = context();
        for source in [
            "xs.map(xs, xs)",
            "xs.filter(xs, xs > 1)",
            "xs.map(x, xs.map(x, x))",
            "xs.map(x, xs.map(y, x)).map(x, x.size())",
            "ls.map(x, x.map(x, x * 2))",
            "ls.filter(x, x.filter(x, x > 0).size() > 0)",
            "xs.map(x, 1, x)",
            "xs.map(x, 'a', x)",
            "xs.map(x, null, x)",
            "zs.map(x, 10 / x > 0, nope)",
            "zs.map(x, true, 10 / x)",
            "[1, 0, 'a'].map(x, x + 1)",
            "[0, 'a'].map(x, 10 / x)",
            "['a', 0].map(x, 10 / x)",
            "zs.filter(x, 10 / x > 0)",
            "nope.map(x, x)",
            "nope.map(x, nope2)",
            "null.map(x, x)",
            "'s'.map(x, x)",
            "{'a': 1}.map(k, k)",
            "m.map(k, true, m[k])",
            "m.map(k, m[k] > 0, k)",
            "m.filter(k, m[k] > 0).size()",
            "xs.map(x, [x]).map(l, l[0])",
            "xs.map(x, xs.filter(y, y > x)).size()",
            "xs.map(x, x).map(x, x) == xs.filter(x, true)",
            "xs.map(x, x) + xs.map(x, x) == [3, 1, 2, 3, 1, 2]",
            "xs.exists(x, xs.map(y, y).exists(z, z == x))",
            "xs.all(x, xs.filter(y, y == x).size() == 1)",
            "xs.exists_one(x, xs.map(y, y * x).exists(z, z == 9))",
            "mixed.map(x, x)",
            "mixed.map(x, type(x))",
            "mixed.filter(x, x == 1)",
            "size(mixed.map(x, [x]))",
            "xs.map(x, x)[3]",
            "xs.map(x, x)[-1]",
            "xs.map(x, x)['a']",
        ] {
            let (count, parsed, linear) = both(source, &ctx).unwrap_or_else(|| panic!("{source}"));
            assert_eq!(
                count,
                source.matches(".map(").count() + source.matches(".filter(").count(),
                "{source}"
            );
            assert_eq!(parsed, linear, "{source}");
        }
    }

    /// The rewrite runs per thread over one shared, compiled expression and
    /// one shared root holding the empty accumulator.
    #[test]
    fn a_shared_rewritten_expression_resolves_alike_on_many_threads() {
        let ctx = context();
        let program =
            Program::compile("ls.map(l, l.filter(x, x > 0).map(x, x * 2)).map(l, l.size())")
                .expect("compiles");
        let want = program.execute(&ctx);
        let mut rewritten = program.expression().clone();
        assert_eq!(accumulate_linearly(&mut rewritten), 4);
        std::thread::scope(|scope| {
            for _ in 0..8 {
                scope.spawn(|| {
                    for _ in 0..2_000 {
                        let inner = ctx.new_inner_scope();
                        assert_eq!(Value::resolve(&rewritten, &inner), want);
                    }
                });
            }
        });
    }

    /// `is_list_accumulation`'s doc says the accumulator is "read nowhere
    /// else", but the check never looks inside the appended element or the
    /// predicate. No CEL source can spell `@result`, so no parsed expression
    /// reaches this; a hand-built (or future-macro) AST that reads its
    /// accumulator in the element is rewritten anyway, and then the
    /// accumulator escapes into the result list.
    #[test]
    fn a_step_that_reads_its_accumulator_is_not_rewritten() {
        let program = Program::compile("xs.map(x, x)").expect("compiles");
        let mut expr = program.expression().clone();
        let Expr::Comprehension(comprehension) = &mut expr.expr else {
            panic!("map is a comprehension");
        };
        let accumulator = comprehension.accu_var.clone();
        let Expr::Call(CallExpr { args, .. }) = &mut comprehension.loop_step.expr else {
            panic!("the step is @result + [x]");
        };
        let Expr::List(list) = &mut args[1].expr else {
            panic!("the appended operand is [x]");
        };
        list.elements[0] = IdedExpr {
            id: 10_000,
            expr: Expr::Ident(accumulator),
        };
        let mut rewritten = expr.clone();
        assert_eq!(
            accumulate_linearly(&mut rewritten),
            0,
            "the accumulator is read in the element"
        );
    }
}
