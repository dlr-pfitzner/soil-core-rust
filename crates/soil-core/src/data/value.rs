use std::collections::BTreeMap;
use std::fmt;

use bytes::Bytes;

use crate::data::{Path, normalize_name};

#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
#[repr(u8)]
pub enum ValueType {
    Null = 0,
    Integer = 1,
    Double = 2,
    String = 3,
    Data = 4,
    Path = 5,
    List = 6,
    Map = 7,
}

impl ValueType {
    pub(crate) fn from_u8(raw: u8) -> Option<Self> {
        match raw {
            0 => Some(Self::Null),
            1 => Some(Self::Integer),
            2 => Some(Self::Double),
            3 => Some(Self::String),
            4 => Some(Self::Data),
            5 => Some(Self::Path),
            6 => Some(Self::List),
            7 => Some(Self::Map),
            _ => None,
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum Value {
    Null,
    Integer(i64),
    Double(f64),
    String(String),
    Data(Bytes),
    Path(Path),
    List(Vec<Value>),
    Map(BTreeMap<String, Value>),
}

impl Value {
    pub fn value_type(&self) -> ValueType {
        match self {
            Self::Null => ValueType::Null,
            Self::Integer(_) => ValueType::Integer,
            Self::Double(_) => ValueType::Double,
            Self::String(_) => ValueType::String,
            Self::Data(_) => ValueType::Data,
            Self::Path(_) => ValueType::Path,
            Self::List(_) => ValueType::List,
            Self::Map(_) => ValueType::Map,
        }
    }

    pub fn path<I, S>(components: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        Self::Path(Path::new(components))
    }

    pub fn int_value(&self) -> Option<i64> {
        match self {
            Self::Integer(value) => Some(*value),
            _ => None,
        }
    }

    pub fn double_value(&self) -> Option<f64> {
        match self {
            Self::Double(value) => Some(*value),
            _ => None,
        }
    }

    pub fn string_value(&self) -> Option<&str> {
        match self {
            Self::String(value) => Some(value),
            _ => None,
        }
    }

    pub fn data_value(&self) -> Option<&Bytes> {
        match self {
            Self::Data(value) => Some(value),
            _ => None,
        }
    }

    pub fn path_value(&self) -> Option<&Path> {
        match self {
            Self::Path(value) => Some(value),
            _ => None,
        }
    }

    pub fn is_null(&self) -> bool {
        matches!(self, Self::Null)
    }

    pub fn list_value(&self) -> Option<&[Value]> {
        match self {
            Self::List(value) => Some(value),
            _ => None,
        }
    }

    pub fn map_value(&self) -> Option<&BTreeMap<String, Value>> {
        match self {
            Self::Map(value) => Some(value),
            _ => None,
        }
    }

    pub fn map<I, K>(entries: I) -> Self
    where
        I: IntoIterator<Item = (K, Value)>,
        K: AsRef<str>,
    {
        let mut map = BTreeMap::new();
        for (key, value) in entries {
            map.insert(normalize_name(key.as_ref()), value);
        }
        Self::Map(map)
    }
}

impl fmt::Display for Value {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Null => formatter.write_str("null"),
            Self::Integer(value) => write!(formatter, "{value}"),
            Self::Double(value) => formatter.write_str(&format_display_float(*value)),
            Self::String(value) => write!(formatter, "'{value}'"),
            Self::Data(value) => write!(formatter, "{} (DATA)", hex::encode(value)),
            Self::Path(value) => write!(formatter, "{value}"),
            Self::List(values) => {
                let values = values
                    .iter()
                    .map(ToString::to_string)
                    .collect::<Vec<_>>()
                    .join(", ");
                formatter.write_str(&values)
            }
            Self::Map(values) => {
                let values = values
                    .iter()
                    .map(|(name, value)| format!("{name} = {value}"))
                    .collect::<Vec<_>>()
                    .join(", ");
                formatter.write_str(&values)
            }
        }
    }
}

fn format_display_float(value: f64) -> String {
    if value.is_nan() {
        return "nan".to_owned();
    }
    if value == f64::INFINITY {
        return "inf".to_owned();
    }
    if value == f64::NEG_INFINITY {
        return "-inf".to_owned();
    }
    let mut result = format!("{value:.16}");
    while result.ends_with('0') {
        result.pop();
    }
    if result.ends_with('.') {
        result.push('0');
    }
    result
}

impl From<()> for Value {
    fn from(_: ()) -> Self {
        Self::Null
    }
}

impl From<bool> for Value {
    fn from(value: bool) -> Self {
        Self::Integer(i64::from(value))
    }
}

impl From<i32> for Value {
    fn from(value: i32) -> Self {
        Self::Integer(i64::from(value))
    }
}

impl From<i64> for Value {
    fn from(value: i64) -> Self {
        Self::Integer(value)
    }
}

impl From<f64> for Value {
    fn from(value: f64) -> Self {
        Self::Double(value)
    }
}

impl From<String> for Value {
    fn from(value: String) -> Self {
        Self::String(value)
    }
}

impl From<&str> for Value {
    fn from(value: &str) -> Self {
        Self::String(value.to_owned())
    }
}

impl From<Bytes> for Value {
    fn from(value: Bytes) -> Self {
        Self::Data(value)
    }
}

impl From<Vec<u8>> for Value {
    fn from(value: Vec<u8>) -> Self {
        Self::Data(Bytes::from(value))
    }
}

impl From<Path> for Value {
    fn from(value: Path) -> Self {
        Self::Path(value)
    }
}

impl From<Vec<Value>> for Value {
    fn from(value: Vec<Value>) -> Self {
        Self::List(value)
    }
}

impl From<BTreeMap<String, Value>> for Value {
    fn from(value: BTreeMap<String, Value>) -> Self {
        let mut normalized = BTreeMap::new();
        for (key, value) in value {
            normalized.insert(normalize_name(&key), value);
        }
        Self::Map(normalized)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use bytes::Bytes;

    use super::Value;
    use crate::Path;

    #[test]
    fn typed_accessors_only_return_the_matching_variant() {
        let integer = Value::Integer(42);
        assert_eq!(integer.int_value(), Some(42));
        assert_eq!(integer.double_value(), None);
        assert!(!integer.is_null());
        assert_eq!(Value::Null.int_value(), None);
        assert!(Value::Null.is_null());
        assert_eq!(Value::from("text").string_value(), Some("text"));
        assert_eq!(Value::Double(2.5).double_value(), Some(2.5));
        assert_eq!(
            Value::Data(Bytes::from_static(b"abc")).data_value(),
            Some(&Bytes::from_static(b"abc"))
        );
        assert_eq!(
            Value::path(["a", "b"]).path_value(),
            Some(&Path::from(["a", "b"]))
        );
        assert_eq!(
            Value::List(vec![Value::Integer(1)]).list_value(),
            Some(&[Value::Integer(1)][..])
        );
        assert_eq!(
            Value::Map(BTreeMap::new()).map_value(),
            Some(&BTreeMap::new())
        );
    }

    #[test]
    fn display_matches_the_reference_style() {
        assert_eq!(Value::Integer(42).to_string(), "42");
        assert_eq!(Value::Double(2.5).to_string(), "2.5");
        assert_eq!(Value::Double(2.0).to_string(), "2.0");
        assert_eq!(Value::Double(f64::NAN).to_string(), "nan");
        assert_eq!(Value::from("text").to_string(), "'text'");
        assert_eq!(Value::Null.to_string(), "null");
        assert_eq!(
            Value::Data(Bytes::from_static(b"\x00\xff")).to_string(),
            "00ff (DATA)"
        );
        assert_eq!(Value::path(["a", "b"]).to_string(), "a > b");
        assert_eq!(
            Value::List(vec![Value::Integer(1), Value::from("x")]).to_string(),
            "1, 'x'"
        );
        assert_eq!(Value::map([("a", Value::Integer(1))]).to_string(), "a = 1");
    }
}
