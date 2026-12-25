//! The parts of a request. Each refuses what makes no sense while it is read, and describes the
//! same rule in its schema.

use std::borrow::Cow;
use std::marker::PhantomData;

use bitmagnet_model::{InfoHash, INFO_HASH_LEN};
use bitmagnet_service::query::{check_time_frame, TorrentContentFacet};
use bitmagnet_service::PageSize;
use chrono::{DateTime, Utc};
use schemars::{json_schema, JsonSchema, Schema, SchemaGenerator};
use serde::de::Error as _;
use serde::{Deserialize, Deserializer, Serialize, Serializer};

/// The largest whole number that JavaScript can keep.
pub(crate) const LARGEST_NUMBER: u64 = (1 << 53) - 1;

/// A whole number from `MIN` to `MAX`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct Whole<const MIN: u64, const MAX: u64>(pub(crate) u64);

impl<'de, const MIN: u64, const MAX: u64> Deserialize<'de> for Whole<MIN, MAX> {
    fn deserialize<D: Deserializer<'de>>(json: D) -> Result<Self, D::Error> {
        let value = u64::deserialize(json)?;
        if (MIN..=MAX).contains(&value) {
            Ok(Self(value))
        } else {
            Err(D::Error::custom(format!(
                "{value} is not from {MIN} to {MAX}"
            )))
        }
    }
}

impl<const MIN: u64, const MAX: u64> JsonSchema for Whole<MIN, MAX> {
    fn inline_schema() -> bool {
        true
    }

    fn schema_name() -> Cow<'static, str> {
        "Whole".into()
    }

    fn json_schema(_: &mut SchemaGenerator) -> Schema {
        json_schema!({ "type": "integer", "minimum": MIN, "maximum": MAX })
    }
}

/// The rows before a page, and how many it has. `usual` counts if there is no `limit`.
pub(crate) fn page_of_rows<const MOST: u64>(
    page: Option<Whole<1, 10_000>>,
    limit: Option<Whole<1, MOST>>,
    usual: u64,
) -> (u32, PageSize) {
    let limit = limit.map_or(usual, |Whole(limit)| limit);
    let page = page.map_or(1, |Whole(page)| page);
    let small = |number| u32::try_from(number).expect("the largest page and limit are small");
    let size = PageSize::new(small(limit)).expect("the largest limit is small");
    (small((page - 1) * limit), size)
}

/// A text of up to `MAX` characters, one of which can be seen.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Text<const MAX: usize>(pub(crate) String);

impl<'de, const MAX: usize> Deserialize<'de> for Text<MAX> {
    fn deserialize<D: Deserializer<'de>>(json: D) -> Result<Self, D::Error> {
        let value = String::deserialize(json)?;
        if value.trim().is_empty() {
            return Err(D::Error::custom("the text is empty"));
        }
        // PostgreSQL cannot keep one, so nothing can match.
        if value.contains('\0') {
            return Err(D::Error::custom("the text has a null character"));
        }
        if value.chars().count() > MAX {
            let message = format!("the text has more than {MAX} characters");
            return Err(D::Error::custom(message));
        }
        Ok(Self(value))
    }
}

impl<const MAX: usize> JsonSchema for Text<MAX> {
    fn inline_schema() -> bool {
        true
    }

    fn schema_name() -> Cow<'static, str> {
        "Text".into()
    }

    fn json_schema(_: &mut SchemaGenerator) -> Schema {
        json_schema!({ "type": "string", "minLength": 1, "maxLength": MAX, "pattern": "\\S" })
    }
}

/// The 40 hexadecimal digits that name a torrent.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Hash(pub(crate) InfoHash);

impl Hash {
    pub(crate) fn all(Distinct(hashes): Distinct<1, Self>) -> Vec<InfoHash> {
        hashes.into_iter().map(|Self(hash)| hash).collect()
    }
}

impl<'de> Deserialize<'de> for Hash {
    fn deserialize<D: Deserializer<'de>>(json: D) -> Result<Self, D::Error> {
        let digits = String::deserialize(json)?;
        // Go takes a `0x` in front as well.
        if digits.len() != 2 * INFO_HASH_LEN {
            return Err(D::Error::custom("an info hash has 40 hexadecimal digits"));
        }
        digits.parse().map(Self).map_err(D::Error::custom)
    }
}

impl JsonSchema for Hash {
    fn schema_name() -> Cow<'static, str> {
        "InfoHash".into()
    }

    fn json_schema(_: &mut SchemaGenerator) -> Schema {
        json_schema!({
            "type": "string",
            "minLength": 40,
            "maxLength": 40,
            "pattern": "^[0-9a-fA-F]{40}$",
            "examples": ["0123456789abcdef0123456789abcdef01234567"],
        })
    }
}

/// From one to a hundred values.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct List<T>(pub(crate) Vec<T>);

/// The most values in any list of a request.
const MOST_VALUES: usize = 100;

impl<'de, T: Deserialize<'de>> Deserialize<'de> for List<T> {
    fn deserialize<D: Deserializer<'de>>(json: D) -> Result<Self, D::Error> {
        let values = Vec::deserialize(json)?;
        if (1..=MOST_VALUES).contains(&values.len()) {
            Ok(Self(values))
        } else {
            let message = format!("{} values, not 1 to {MOST_VALUES}", values.len());
            Err(D::Error::custom(message))
        }
    }
}

impl<T: JsonSchema> JsonSchema for List<T> {
    fn inline_schema() -> bool {
        true
    }

    fn schema_name() -> Cow<'static, str> {
        format!("List_of_{}", T::schema_name()).into()
    }

    fn json_schema(schemas: &mut SchemaGenerator) -> Schema {
        json_schema!({
            "type": "array",
            "items": schemas.subschema_for::<T>(),
            "minItems": 1,
            "maxItems": MOST_VALUES,
        })
    }
}

/// From `MIN` to a hundred values, no two of them the same.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Distinct<const MIN: usize, T>(pub(crate) Vec<T>);

impl<'de, const MIN: usize, T: Deserialize<'de> + PartialEq> Deserialize<'de> for Distinct<MIN, T> {
    fn deserialize<D: Deserializer<'de>>(json: D) -> Result<Self, D::Error> {
        let values: Vec<T> = Vec::deserialize(json)?;
        if !(MIN..=MOST_VALUES).contains(&values.len()) {
            let message = format!("{} values, not {MIN} to {MOST_VALUES}", values.len());
            return Err(D::Error::custom(message));
        }
        let is_repeated = |at: &usize| values[..*at].contains(&values[*at]);
        if let Some(at) = (0..values.len()).find(is_repeated) {
            let message = format!("the value at {at} is there twice");
            return Err(D::Error::custom(message));
        }
        Ok(Self(values))
    }
}

impl<const MIN: usize, T: JsonSchema> JsonSchema for Distinct<MIN, T> {
    fn inline_schema() -> bool {
        true
    }

    fn schema_name() -> Cow<'static, str> {
        format!("Distinct_{}", T::schema_name()).into()
    }

    fn json_schema(schemas: &mut SchemaGenerator) -> Schema {
        json_schema!({
            "type": "array",
            "items": schemas.subschema_for::<T>(),
            "minItems": MIN,
            "maxItems": MOST_VALUES,
            "uniqueItems": true,
        })
    }
}

/// A value that can be `null`, and that a request has to have all the same.
///
/// An `Option` can be left out. That is no good where `null` asks for more than a value does.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub(crate) struct OrNull<T>(pub(crate) Option<T>);

impl<T: JsonSchema> JsonSchema for OrNull<T> {
    fn inline_schema() -> bool {
        true
    }

    fn schema_name() -> Cow<'static, str> {
        format!("OrNull_{}", T::schema_name()).into()
    }

    fn json_schema(schemas: &mut SchemaGenerator) -> Schema {
        <Option<T>>::json_schema(schemas)
    }
}

/// The name of a tag.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Tag(pub(crate) bitmagnet_service::Tag);

impl<'de> Deserialize<'de> for Tag {
    fn deserialize<D: Deserializer<'de>>(json: D) -> Result<Self, D::Error> {
        let name = String::deserialize(json)?;
        let refused = format!("{name:?} is not a tag");
        let tag = bitmagnet_service::Tag::new(name);
        tag.map(Self).ok_or_else(|| D::Error::custom(refused))
    }
}

impl JsonSchema for Tag {
    fn schema_name() -> Cow<'static, str> {
        "Tag".into()
    }

    fn json_schema(_: &mut SchemaGenerator) -> Schema {
        use bitmagnet_service::Tag;

        json_schema!({
            "type": "string",
            "minLength": 1,
            "maxLength": Tag::LONGEST,
            "pattern": Tag::PATTERN,
            "description": "Letters from `a` to `z`, digits, and a `-` between them.",
        })
    }
}

/// A UUID in the usual form, with small letters.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Uuid(pub(crate) String);

impl<'de> Deserialize<'de> for Uuid {
    fn deserialize<D: Deserializer<'de>>(json: D) -> Result<Self, D::Error> {
        let value = String::deserialize(json)?;
        let is_uuid = value.len() == 36
            && value.bytes().enumerate().all(|(at, byte)| match at {
                8 | 13 | 18 | 23 => byte == b'-',
                _ => matches!(byte, b'0'..=b'9' | b'a'..=b'f'),
            });
        if is_uuid {
            Ok(Self(value))
        } else {
            Err(D::Error::custom("that is not a UUID with small letters"))
        }
    }
}

impl JsonSchema for Uuid {
    fn inline_schema() -> bool {
        true
    }

    fn schema_name() -> Cow<'static, str> {
        "Uuid".into()
    }

    fn json_schema(_: &mut SchemaGenerator) -> Schema {
        json_schema!({
            "type": "string",
            "format": "uuid",
            "minLength": 36,
            "maxLength": 36,
            "pattern": "^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$",
            "examples": ["f81d4fae-7dec-41d0-a765-00a0c91e6bf6"],
        })
    }
}

/// A moment as an answer has it, to the microsecond.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Moment(pub(crate) DateTime<Utc>);

impl<'de> Deserialize<'de> for Moment {
    fn deserialize<D: Deserializer<'de>>(json: D) -> Result<Self, D::Error> {
        let value = String::deserialize(json)?;
        let moment = DateTime::parse_from_rfc3339(&value).map_err(D::Error::custom)?;
        // PostgreSQL would round it.
        if !moment.timestamp_subsec_nanos().is_multiple_of(1_000) {
            return Err(D::Error::custom("more digits than microseconds have"));
        }
        Ok(Self(moment.to_utc()))
    }
}

impl JsonSchema for Moment {
    fn inline_schema() -> bool {
        true
    }

    fn schema_name() -> Cow<'static, str> {
        "Moment".into()
    }

    fn json_schema(_: &mut SchemaGenerator) -> Schema {
        json_schema!({
            "type": "string",
            "format": "date-time",
            "minLength": 20,
            "maxLength": 32,
            "examples": ["2024-01-31T12:00:00.123456Z"],
        })
    }
}

/// A facet whose values are the same in every database.
pub(crate) trait Fixed {
    /// Its name in the description.
    const NAME: &'static str;
    const FACET: TorrentContentFacet;

    /// Its values, but for the one that stands for "unknown".
    fn values() -> impl Iterator<Item = &'static str> {
        let values = Self::FACET.fixed_values().unwrap_or_default();
        let values = values.iter().map(|(value, _)| *value);
        values.filter(|value| *value != "null")
    }
}

macro_rules! fixed {
    ($($name:ident),+) => {$(
        #[derive(Debug, Clone, Copy, PartialEq, Eq)]
        pub(crate) struct $name;

        impl Fixed for $name {
            const NAME: &'static str = stringify!($name);
            const FACET: TorrentContentFacet = TorrentContentFacet::$name;
        }
    )+};
}
fixed!(
    ContentType,
    FileType,
    Language,
    VideoResolution,
    VideoSource
);

/// One value of a facet, in a request or in an answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ValueOf<F>(pub(crate) &'static str, PhantomData<F>);

impl<F: Fixed> ValueOf<F> {
    /// Nothing if the facet has no such value.
    pub(crate) fn new(name: &str) -> Option<Self> {
        let value = F::values().find(|value| *value == name)?;
        Some(Self(value, PhantomData))
    }
}

impl From<bitmagnet_model::ContentType> for ValueOf<ContentType> {
    fn from(value: bitmagnet_model::ContentType) -> Self {
        Self::new(value.as_str()).expect("the facet has every type")
    }
}

impl From<bitmagnet_model::FileType> for ValueOf<FileType> {
    fn from(value: bitmagnet_model::FileType) -> Self {
        Self::new(value.as_str()).expect("the facet has every type")
    }
}

impl<F> Serialize for ValueOf<F> {
    fn serialize<S: Serializer>(&self, json: S) -> Result<S::Ok, S::Error> {
        json.serialize_str(self.0)
    }
}

impl<'de, F: Fixed> Deserialize<'de> for ValueOf<F> {
    fn deserialize<D: Deserializer<'de>>(json: D) -> Result<Self, D::Error> {
        let given = String::deserialize(json)?;
        Self::new(&given).ok_or_else(|| D::Error::custom(format!("{given:?} is not a {}", F::NAME)))
    }
}

impl<F: Fixed> JsonSchema for ValueOf<F> {
    fn schema_name() -> Cow<'static, str> {
        F::NAME.into()
    }

    fn json_schema(_: &mut SchemaGenerator) -> Schema {
        json_schema!({ "type": "string", "enum": F::values().collect::<Vec<_>>() })
    }
}

/// A moment, as RFC 3339 writes it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Moment(pub(crate) DateTime<Utc>);

impl<'de> Deserialize<'de> for Moment {
    fn deserialize<D: Deserializer<'de>>(json: D) -> Result<Self, D::Error> {
        let Text(text) = Text::<LONGEST_MOMENT>::deserialize(json)?;
        let moment = DateTime::parse_from_rfc3339(&text).map_err(|error| {
            D::Error::custom(format!("not a time such as 2024-01-31T23:59:59Z: {error}"))
        })?;
        Ok(Self(moment.to_utc()))
    }
}

/// With nanoseconds and an offset it is 35 characters long.
const LONGEST_MOMENT: usize = 40;

impl JsonSchema for Moment {
    fn schema_name() -> Cow<'static, str> {
        "Moment".into()
    }

    fn json_schema(_: &mut SchemaGenerator) -> Schema {
        json_schema!({
            "description": "A moment, as RFC 3339 writes it.",
            "type": "string",
            "format": "date-time",
            "maxLength": LONGEST_MOMENT,
            "examples": ["2024-01-31T23:59:59Z"],
        })
    }
}

/// When something was published, in words such as `7d`, `last month` or
/// `2024-01-01 to 2024-01-31`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct TimeFrame(pub(crate) String);

impl<'de> Deserialize<'de> for TimeFrame {
    fn deserialize<D: Deserializer<'de>>(json: D) -> Result<Self, D::Error> {
        let Text(value) = Text::<100>::deserialize(json)?;
        check_time_frame(&value).map_err(D::Error::custom)?;
        Ok(Self(value))
    }
}

impl JsonSchema for TimeFrame {
    fn schema_name() -> Cow<'static, str> {
        "TimeFrame".into()
    }

    fn json_schema(schemas: &mut SchemaGenerator) -> Schema {
        let mut schema = Text::<100>::json_schema(schemas);
        let words =
            "A number and one of `s`, `m`, `h`, `d`, `w`, `M` and `y`; `today`, `yesterday`, \
                     or `this` and `last` with `week`, `month` and `year`; a date; or two dates \
                     with ` to ` between them.";
        schema.insert("description".to_owned(), words.into());
        let examples = ["7d", "last month", "2024-01-01 to 2024-01-31"];
        schema.insert("examples".to_owned(), examples.into_iter().collect());
        schema
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// An answer takes any type that there is, so each needs a name in the description. The facet has
    /// the names of all, and these are the types themselves.
    #[test]
    fn every_type_has_a_name() {
        use bitmagnet_model as model;

        let types = (1..).map_while(model::ContentType::from_proto_value);
        let names: Vec<_> = types.map(|it| ValueOf::<ContentType>::from(it).0).collect();
        assert_eq!(names.len(), ContentType::values().count(), "{names:?}");

        let types = (1..).map_while(model::FileType::from_proto_value);
        let names: Vec<_> = types.map(|it| ValueOf::<FileType>::from(it).0).collect();
        assert_eq!(names.len(), FileType::values().count(), "{names:?}");
    }

    #[test]
    fn an_info_hash_has_forty_digits_and_nothing_else() {
        let read = |text: &str| serde_json::from_value::<Hash>(text.into());
        let digits = "0123456789abcdefABCDEF0123456789abcdef01";
        assert_eq!(read(digits).unwrap().0.to_string(), digits.to_lowercase());
        for wrong in [
            "",
            &digits[1..],
            &format!("{digits}0"),
            &format!("0x{digits}"),
            &format!("0x{}", &digits[2..]),
            &format!("{} ", &digits[1..]),
            &"g".repeat(40),
            &"é".repeat(20),
        ] {
            assert!(read(wrong).is_err(), "{wrong:?}");
        }
    }
}
