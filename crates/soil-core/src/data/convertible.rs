use thiserror::Error;

use crate::data::{SampleTree, Value};

#[derive(Clone, Debug, Eq, PartialEq, Error)]
#[error("conversion failed: {0}")]
pub struct ConversionError(String);

impl ConversionError {
    pub fn new(message: impl Into<String>) -> Self {
        Self(message.into())
    }
}

pub trait ValueConvertible: Sized {
    fn from_value(value: &Value) -> Option<Self>;
    fn to_value(&self) -> Result<Value, ConversionError>;
}

pub trait SampleTreeConvertible: Sized {
    fn from_tree(tree: &SampleTree) -> Option<Self>;
    fn to_tree(&self) -> Result<SampleTree, ConversionError>;
}

pub(crate) fn from_root_tree<T: ValueConvertible>(tree: &SampleTree) -> Option<T> {
    tree.newest_value_as()
}

pub(crate) fn to_root_tree<T: ValueConvertible>(value: &T) -> Result<SampleTree, ConversionError> {
    Ok(SampleTree::of_value(value.to_value()?, None))
}
