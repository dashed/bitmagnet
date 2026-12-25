//! Requests that are just outside the description, made from the description itself.

use serde_json::{json, Map, Value};

/// A part of the description, without references and without "or null".
pub(crate) struct Schema<'a> {
    description: &'a Value,
    schema: &'a Value,
    takes_null: bool,
}

impl<'a> Schema<'a> {
    pub(crate) fn new(description: &'a Value, schema: &'a Value) -> Self {
        let mut this = Self {
            description,
            schema,
            takes_null: false,
        };
        loop {
            if let Some(name) = this.schema.get("$ref") {
                let pointer = name.as_str().expect("a reference").trim_start_matches('#');
                this.schema = description.pointer(pointer).expect(pointer);
            } else if let Some(choices) = this.schema.get("anyOf") {
                let choices = choices.as_array().expect("choices");
                let null = json!({ "type": "null" });
                let mut others = choices.iter().filter(|choice| **choice != null);
                this.schema = others.next().expect("a choice");
                assert!(others.next().is_none(), "one choice or null: {choices:?}");
                this.takes_null = true;
            } else {
                this.takes_null |= this.is("null");
                return this;
            }
        }
    }

    fn is(&self, kind: &str) -> bool {
        match &self.schema["type"] {
            Value::Array(kinds) => kinds.iter().any(|it| it == kind),
            one => one == kind,
        }
    }

    fn number(&self, key: &str) -> Option<u64> {
        self.schema.get(key)?.as_u64()
    }

    fn part(&self, schema: &'a Value) -> Self {
        Self::new(self.description, schema)
    }

    /// The names that it takes, if it takes only some. One with a value is in [`Self::objects`].
    fn names(&self) -> Option<Vec<&'a Value>> {
        if let Some(names) = self.schema.get("enum") {
            return Some(names.as_array().expect("names").iter().collect());
        }
        // Names with a comment each.
        let choices = self.schema.get("oneOf")?.as_array().expect("choices");
        let mut names = Vec::new();
        for choice in choices.iter().filter(|choice| choice["type"] != "object") {
            match choice.get("const") {
                Some(name) => names.push(name),
                None => names.extend(choice["enum"].as_array().expect("names")),
            }
        }
        Some(names)
    }

    /// The names with a value, and what each value can be.
    fn objects(&self) -> Vec<(&'a str, Self)> {
        let choices = self.schema.get("oneOf").and_then(Value::as_array);
        let objects = choices.into_iter().flatten();
        let fields = objects.filter_map(|choice| choice["properties"].as_object());
        let of = |fields: &'a Map<String, Value>| {
            assert_eq!(fields.len(), 1, "one name with a value: {fields:?}");
            fields.iter().next()
        };
        let fields = fields.filter_map(of);
        fields
            .map(|(name, value)| (name.as_str(), self.part(value)))
            .collect()
    }

    /// The smallest value that it takes.
    fn smallest(&self) -> Value {
        if let Some(names) = self.names() {
            return match (names.first(), &self.objects()[..]) {
                (Some(name), _) => (*name).clone(),
                (None, [(name, value), ..]) => json!({ *name: value.smallest() }),
                (None, []) => panic!("nothing to choose: {}", self.schema),
            };
        }
        if self.is("object") {
            let required = self.schema["required"].as_array();
            let fields = required.into_iter().flatten().map(|name| {
                let name = name.as_str().expect("a name");
                let field = self.part(&self.schema["properties"][name]);
                (name.to_owned(), field.smallest())
            });
            return Value::Object(fields.collect());
        }
        if self.is("array") {
            let least = self.number("minItems").unwrap_or(0) as usize;
            return Value::Array(vec![self.part(&self.schema["items"]).smallest(); least]);
        }
        if self.is("integer") {
            return self.schema["minimum"].clone();
        }
        if self.is("boolean") {
            return json!(false);
        }
        // It can be a time, so any text would not do.
        json!(self.schema["examples"][0].as_str().unwrap_or("a"))
    }
}

/// A request with one part replaced.
type Around<'a> = dyn Fn(Value) -> Value + 'a;

/// A request that is wrong, and the fields that its error can name.
pub(crate) type Wrong = (Value, Vec<String>);

/// Adds requests that are wrong at `path`, or in a part of it.
pub(crate) fn find(schema: &Schema<'_>, path: &str, around: &Around<'_>, found: &mut Vec<Wrong>) {
    let mut wrong = |value: Value| found.push((around(value), vec![path.to_owned()]));
    if !schema.takes_null {
        wrong(Value::Null);
    }
    if let Some(names) = schema.names() {
        wrong(json!("no such name"));
        wrong(json!(5));
        wrong(json!({}));
        wrong(json!({ "no such name": 1 }));
        wrong(json!([schema.smallest()]));
        let objects = schema.objects();
        let all = objects
            .iter()
            .map(|(name, value)| ((*name).to_owned(), value.smallest()));
        let all = Map::from_iter(all);
        if all.len() > 1 {
            wrong(Value::Object(all));
        }
        // A name without a value has none, and one with a value needs it. Some names are read as a text,
        // and then the object is what is wrong. The description is the same for both.
        for name in names {
            let name = name.as_str().expect("a name");
            let fields = vec![path.to_owned(), format!("{path}.{name}")];
            found.push((around(json!({ name: null })), fields));
        }
        for (name, value) in objects {
            let path = format!("{path}.{name}");
            found.push((around(json!(name)), vec![path.clone()]));
            find(
                &value,
                &path,
                &|value| around(json!({ name: value })),
                found,
            );
        }
        return;
    }
    if schema.is("object") {
        wrong(json!([]));
        wrong(json!([1, 2]));
        wrong(json!("a"));
        let at = |name: &str| {
            let dot = if path.is_empty() { "" } else { "." };
            format!("{path}{dot}{name}")
        };
        let with = |name: &str, value: Value| {
            let mut object = schema.smallest();
            object[name] = value;
            around(object)
        };
        let unknown = with("no such field", json!(1));
        found.push((unknown, vec![at("no such field")]));
        for name in schema.schema["required"].as_array().into_iter().flatten() {
            let mut object = schema.smallest();
            let fields = object.as_object_mut().expect("an object");
            fields.remove(name.as_str().expect("a name"));
            found.push((around(object), vec![path.to_owned()]));
        }
        let properties = schema.schema["properties"].as_object().expect("properties");
        for (name, property) in properties {
            let part = schema.part(property);
            find(&part, &at(name), &|value| with(name, value), found);
        }
        return;
    }
    if schema.is("array") {
        wrong(json!({}));
        wrong(json!("a"));
        let item = schema.part(&schema.schema["items"]);
        let most = schema.number("maxItems").expect("a maximum") as usize;
        wrong(Value::Array(vec![item.smallest(); most + 1]));
        if schema.number("minItems") == Some(1) {
            wrong(json!([]));
        }
        if schema.schema["uniqueItems"] == true {
            wrong(json!([item.smallest(), item.smallest()]));
        }
        let first = |value: Value| around(json!([value]));
        return find(&item, &format!("{path}[0]"), &first, found);
    }
    if schema.is("integer") {
        let (least, most) = (schema.number("minimum"), schema.number("maximum"));
        wrong(json!(least.expect("a minimum") as i64 - 1));
        wrong(json!(most.expect("a maximum") + 1));
        wrong(json!(1.5));
        return wrong(json!("1"));
    }
    if schema.is("boolean") {
        wrong(json!(0));
        return wrong(json!("true"));
    }
    assert!(schema.is("string"), "{path}: {}", schema.schema);
    let most = schema.number("maxLength").expect("a maximum") as usize;
    wrong(json!("é".repeat(most + 1)));
    wrong(json!(""));
    wrong(json!(" "));
    wrong(json!(5));
}
