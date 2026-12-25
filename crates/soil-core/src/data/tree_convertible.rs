use std::collections::{BTreeMap, BTreeSet};

use bytes::Bytes;

use crate::data::convertible::{from_root_tree, to_root_tree};
use crate::data::{
    ConversionError, Path, SampleTree, SampleTreeConvertible, Timestamp, Value, ValueConvertible,
};

impl SampleTreeConvertible for SampleTree {
    fn from_tree(tree: &SampleTree) -> Option<Self> {
        Some(tree.clone())
    }

    fn to_tree(&self) -> Result<SampleTree, ConversionError> {
        Ok(self.clone())
    }
}

macro_rules! impl_root_convertible {
    ($($type:ty),+ $(,)?) => {
        $(
            impl SampleTreeConvertible for $type {
                fn from_tree(tree: &SampleTree) -> Option<Self> {
                    from_root_tree(tree)
                }

                fn to_tree(&self) -> Result<SampleTree, ConversionError> {
                    to_root_tree(self)
                }
            }
        )+
    };
}

impl_root_convertible!(
    Value,
    (),
    bool,
    i8,
    i16,
    i32,
    i64,
    isize,
    u8,
    u16,
    u32,
    u64,
    usize,
    f32,
    f64,
    String,
    Bytes,
    Path,
    Timestamp
);

impl<T: ValueConvertible> SampleTreeConvertible for Option<T> {
    fn from_tree(tree: &SampleTree) -> Option<Self> {
        from_root_tree(tree)
    }

    fn to_tree(&self) -> Result<SampleTree, ConversionError> {
        to_root_tree(self)
    }
}

impl<T: ValueConvertible> SampleTreeConvertible for Vec<T> {
    fn from_tree(tree: &SampleTree) -> Option<Self> {
        from_root_tree(tree)
    }

    fn to_tree(&self) -> Result<SampleTree, ConversionError> {
        to_root_tree(self)
    }
}

impl<T: ValueConvertible, const N: usize> SampleTreeConvertible for [T; N] {
    fn from_tree(tree: &SampleTree) -> Option<Self> {
        from_root_tree(tree)
    }

    fn to_tree(&self) -> Result<SampleTree, ConversionError> {
        to_root_tree(self)
    }
}

impl<T: ValueConvertible + Ord> SampleTreeConvertible for BTreeSet<T> {
    fn from_tree(tree: &SampleTree) -> Option<Self> {
        from_root_tree(tree)
    }

    fn to_tree(&self) -> Result<SampleTree, ConversionError> {
        to_root_tree(self)
    }
}

impl<T: ValueConvertible> SampleTreeConvertible for BTreeMap<String, T> {
    fn from_tree(tree: &SampleTree) -> Option<Self> {
        from_root_tree(tree)
    }

    fn to_tree(&self) -> Result<SampleTree, ConversionError> {
        to_root_tree(self)
    }
}
