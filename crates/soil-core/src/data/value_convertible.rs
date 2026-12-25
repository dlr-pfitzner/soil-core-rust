use std::collections::{BTreeMap, BTreeSet};

use bytes::Bytes;

use crate::data::{ConversionError, Path, Timestamp, Value, ValueConvertible};

impl ValueConvertible for Value {
    fn from_value(value: &Value) -> Option<Self> {
        Some(value.clone())
    }

    fn to_value(&self) -> Result<Value, ConversionError> {
        Ok(self.clone())
    }
}

impl ValueConvertible for () {
    fn from_value(value: &Value) -> Option<Self> {
        matches!(value, Value::Null).then_some(())
    }

    fn to_value(&self) -> Result<Value, ConversionError> {
        Ok(Value::Null)
    }
}

impl ValueConvertible for bool {
    fn from_value(value: &Value) -> Option<Self> {
        match value {
            Value::Integer(value) => Some(*value != 0),
            _ => None,
        }
    }

    fn to_value(&self) -> Result<Value, ConversionError> {
        Ok(Value::Integer(i64::from(*self)))
    }
}

macro_rules! impl_signed_integer {
    ($($type:ty),+ $(,)?) => {
        $(
            impl ValueConvertible for $type {
                fn from_value(value: &Value) -> Option<Self> {
                    match value {
                        Value::Integer(value) => <$type>::try_from(*value).ok(),
                        Value::Double(value) => {
                            if !value.is_finite() || value.fract() != 0.0 {
                                return None;
                            }
                            const MIN: f64 = <$type>::MIN as f64;
                            const UPPER: f64 = -(<$type>::MIN as f64);
                            if *value >= MIN && *value < UPPER {
                                Some(*value as $type)
                            } else {
                                None
                            }
                        }
                        _ => None,
                    }
                }

                fn to_value(&self) -> Result<Value, ConversionError> {
                    Ok(Value::Integer(*self as i64))
                }
            }
        )+
    };
}

macro_rules! impl_unsigned_integer {
    ($($type:ty),+ $(,)?) => {
        $(
            impl ValueConvertible for $type {
                fn from_value(value: &Value) -> Option<Self> {
                    match value {
                        Value::Integer(value) => <$type>::try_from(*value).ok(),
                        Value::Double(value) => {
                            if !value.is_finite() || value.fract() != 0.0 {
                                return None;
                            }
                            const UPPER: f64 = (<$type>::MAX as f64) + 1.0;
                            if *value >= 0.0 && *value < UPPER {
                                Some(*value as $type)
                            } else {
                                None
                            }
                        }
                        _ => None,
                    }
                }

                fn to_value(&self) -> Result<Value, ConversionError> {
                    i64::try_from(*self).map(Value::Integer).map_err(|_| {
                        ConversionError::new(format!(
                            "integer {} is outside the SOIL i64 range",
                            self
                        ))
                    })
                }
            }
        )+
    };
}

impl_signed_integer!(i8, i16, i32, i64, isize);
impl_unsigned_integer!(u8, u16, u32, u64, usize);

impl ValueConvertible for f64 {
    fn from_value(value: &Value) -> Option<Self> {
        match value {
            Value::Integer(value) => Some(*value as f64),
            Value::Double(value) => Some(*value),
            _ => None,
        }
    }

    fn to_value(&self) -> Result<Value, ConversionError> {
        Ok(Value::Double(*self))
    }
}

impl ValueConvertible for f32 {
    fn from_value(value: &Value) -> Option<Self> {
        match value {
            Value::Integer(value) => Some(*value as f32),
            Value::Double(value) => {
                let converted = *value as f32;
                if value.is_finite() && !converted.is_finite() {
                    None
                } else {
                    Some(converted)
                }
            }
            _ => None,
        }
    }

    fn to_value(&self) -> Result<Value, ConversionError> {
        Ok(Value::Double(f64::from(*self)))
    }
}

macro_rules! impl_cloned_variant {
    ($($type:ty => $variant:ident),+ $(,)?) => {
        $(
            impl ValueConvertible for $type {
                fn from_value(value: &Value) -> Option<Self> {
                    match value {
                        Value::$variant(value) => Some(value.clone()),
                        _ => None,
                    }
                }

                fn to_value(&self) -> Result<Value, ConversionError> {
                    Ok(Value::$variant(self.clone()))
                }
            }
        )+
    };
}

impl_cloned_variant!(String => String, Bytes => Data, Path => Path);

impl ValueConvertible for Timestamp {
    fn from_value(value: &Value) -> Option<Self> {
        let seconds = match value {
            Value::Integer(value) => *value as f64,
            Value::Double(value) => *value,
            _ => return None,
        };
        Self::from_unix_seconds(seconds).ok()
    }

    fn to_value(&self) -> Result<Value, ConversionError> {
        Ok(Value::Double(self.as_unix_seconds()))
    }
}

impl<T: ValueConvertible> ValueConvertible for Option<T> {
    fn from_value(value: &Value) -> Option<Self> {
        if let Some(converted) = T::from_value(value) {
            return Some(Some(converted));
        }
        if matches!(value, Value::Null) {
            Some(None)
        } else {
            None
        }
    }

    fn to_value(&self) -> Result<Value, ConversionError> {
        match self {
            Some(value) => value.to_value(),
            None => Ok(Value::Null),
        }
    }
}

fn list_from_value<T: ValueConvertible>(value: &Value) -> Option<Vec<T>> {
    let values = match value {
        Value::List(values) => values,
        _ => return None,
    };
    let mut result = Vec::with_capacity(values.len());
    for value in values {
        result.push(T::from_value(value)?);
    }
    Some(result)
}

fn iter_to_value<'a, T, I>(values: I) -> Result<Value, ConversionError>
where
    T: ValueConvertible + 'a,
    I: IntoIterator<Item = &'a T>,
{
    let mut result = Vec::new();
    for (index, value) in values.into_iter().enumerate() {
        result.push(
            value
                .to_value()
                .map_err(|error| ConversionError::new(format!("list element {index}: {error}")))?,
        );
    }
    Ok(Value::List(result))
}

impl<T: ValueConvertible> ValueConvertible for Vec<T> {
    fn from_value(value: &Value) -> Option<Self> {
        list_from_value(value)
    }

    fn to_value(&self) -> Result<Value, ConversionError> {
        iter_to_value(self)
    }
}

impl<T: ValueConvertible, const N: usize> ValueConvertible for [T; N] {
    fn from_value(value: &Value) -> Option<Self> {
        let values = list_from_value(value)?;
        if values.len() != N {
            return None;
        }
        values.try_into().ok()
    }

    fn to_value(&self) -> Result<Value, ConversionError> {
        iter_to_value(self)
    }
}

impl<T: ValueConvertible + Ord> ValueConvertible for BTreeSet<T> {
    fn from_value(value: &Value) -> Option<Self> {
        Some(list_from_value(value)?.into_iter().collect())
    }

    fn to_value(&self) -> Result<Value, ConversionError> {
        iter_to_value(self)
    }
}

impl<T: ValueConvertible> ValueConvertible for BTreeMap<String, T> {
    fn from_value(value: &Value) -> Option<Self> {
        let values = match value {
            Value::Map(values) => values,
            _ => return None,
        };
        let mut result = BTreeMap::new();
        for (key, value) in values {
            result.insert(key.clone(), T::from_value(value)?);
        }
        Some(result)
    }

    fn to_value(&self) -> Result<Value, ConversionError> {
        let mut result = BTreeMap::new();
        for (key, value) in self {
            result.insert(
                key.clone(),
                value
                    .to_value()
                    .map_err(|error| ConversionError::new(format!("map entry {key:?}: {error}")))?,
            );
        }
        Ok(Value::from(result))
    }
}
