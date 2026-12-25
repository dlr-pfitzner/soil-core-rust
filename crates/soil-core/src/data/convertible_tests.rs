use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Debug;

use bytes::Bytes;

use super::{
    ConversionError, Path, Sample, SampleTree, SampleTreeConvertible, Timestamp, Value,
    ValueConvertible,
};

fn roundtrip<T>(value: T, expected: Value)
where
    T: ValueConvertible + Debug + PartialEq,
{
    assert_eq!(value.to_value().unwrap(), expected);
    assert_eq!(T::from_value(&expected), Some(value));
}

#[test]
fn primitive_values_roundtrip_through_value_convertible() {
    roundtrip((), Value::Null);
    roundtrip(true, Value::Integer(1));
    roundtrip(false, Value::Integer(0));
    roundtrip(42i8, Value::Integer(42));
    roundtrip(42i16, Value::Integer(42));
    roundtrip(42i32, Value::Integer(42));
    roundtrip(42i64, Value::Integer(42));
    roundtrip(42isize, Value::Integer(42));
    roundtrip(42u8, Value::Integer(42));
    roundtrip(42u16, Value::Integer(42));
    roundtrip(42u32, Value::Integer(42));
    roundtrip(42u64, Value::Integer(42));
    roundtrip(42usize, Value::Integer(42));
    roundtrip(2.5f64, Value::Double(2.5));
    roundtrip(1.5f32, Value::Double(1.5));
    roundtrip("abc".to_owned(), Value::String("abc".to_owned()));
    roundtrip(
        Bytes::from_static(&[1, 2]),
        Value::Data(Bytes::from_static(&[1, 2])),
    );
    let path = Path::from(["a", "b"]);
    roundtrip(path.clone(), Value::Path(path));
    roundtrip(
        Timestamp::from_unix_micros(100_000_000),
        Value::Double(100.0),
    );
    let value = Value::List(vec![Value::Integer(1), Value::String("a".to_owned())]);
    roundtrip(value.clone(), value);
}

#[test]
fn integer_conversions_are_exact_and_never_clamp() {
    assert_eq!(u8::from_value(&Value::Integer(300)), None);
    assert_eq!(i8::from_value(&Value::Integer(1000)), None);
    assert_eq!(i8::from_value(&Value::Integer(-1000)), None);
    assert_eq!(u32::from_value(&Value::Integer(-1)), None);
    assert_eq!(i32::from_value(&Value::Integer(i64::MAX)), None);
    assert_eq!(i32::from_value(&Value::Double(3.0)), Some(3));
    assert_eq!(i32::from_value(&Value::Double(-3.0)), Some(-3));
    assert_eq!(i32::from_value(&Value::Double(3.5)), None);
    assert_eq!(i32::from_value(&Value::Double(1e30)), None);
    assert_eq!(
        i64::from_value(&Value::Double(i64::MIN as f64)),
        Some(i64::MIN)
    );
    assert_eq!(i64::from_value(&Value::Double(i64::MAX as f64)), None);
    assert_eq!(u64::from_value(&Value::Double(u64::MAX as f64)), None);
    assert_eq!(u64::from_value(&Value::Double(5.0)), Some(5));
    for value in [f64::INFINITY, f64::NEG_INFINITY, f64::NAN] {
        assert_eq!(i64::from_value(&Value::Double(value)), None);
        assert_eq!(u64::from_value(&Value::Double(value)), None);
    }
    assert_eq!(i32::from_value(&Value::String("3".to_owned())), None);
    assert!(u64::MAX.to_value().is_err());
    assert!(Sample::try_new(u64::MAX, None).is_err());
    assert!(SampleTree::try_of_value(u64::MAX, None).is_err());
}

#[test]
fn float_conversions_reject_overflow_but_preserve_non_finite_values() {
    assert_eq!(f32::from_value(&Value::Double(1e300)), None);
    assert_eq!(f32::from_value(&Value::Double(-1e300)), None);
    assert_eq!(
        f32::from_value(&Value::Double(f64::INFINITY)),
        Some(f32::INFINITY)
    );
    assert!(f32::from_value(&Value::Double(f64::NAN)).unwrap().is_nan());
    assert_eq!(
        f32::from_value(&Value::Double(f64::from(f32::MAX))),
        Some(f32::MAX)
    );
    assert_eq!(
        f32::from_value(&Value::Integer(i64::MAX)),
        Some(i64::MAX as f32)
    );
    assert_eq!(f64::from_value(&Value::Integer(3)), Some(3.0));
    assert_eq!(
        f32::MAX.to_value().unwrap(),
        Value::Double(f64::from(f32::MAX))
    );
    assert_eq!(
        f64::INFINITY.to_value().unwrap(),
        Value::Double(f64::INFINITY)
    );
}

#[test]
fn containers_roundtrip_and_reject_invalid_elements() {
    roundtrip(
        vec![1i32, 2],
        Value::List(vec![Value::Integer(1), Value::Integer(2)]),
    );
    roundtrip(
        [1i16, 2],
        Value::List(vec![Value::Integer(1), Value::Integer(2)]),
    );
    roundtrip(
        BTreeMap::from([("a".to_owned(), 1i32)]),
        Value::map([("a", Value::Integer(1))]),
    );
    roundtrip(
        BTreeSet::from([2, 1, 2]),
        Value::List(vec![Value::Integer(1), Value::Integer(2)]),
    );
    roundtrip(
        vec!["a".to_owned(), "b".to_owned()],
        Value::List(vec![
            Value::String("a".to_owned()),
            Value::String("b".to_owned()),
        ]),
    );
    roundtrip(
        vec![1u8, 2],
        Value::List(vec![Value::Integer(1), Value::Integer(2)]),
    );

    let invalid_list = Value::List(vec![Value::Integer(1), Value::String("a".to_owned())]);
    assert_eq!(Vec::<i32>::from_value(&invalid_list), None);
    assert_eq!(BTreeSet::<i32>::from_value(&invalid_list), None);
    assert_eq!(Vec::<i32>::from_value(&Value::Map(BTreeMap::new())), None);
    assert_eq!(
        <[i32; 2]>::from_value(&Value::List(vec![Value::Integer(1)])),
        None
    );
    assert_eq!(
        BTreeMap::<String, i32>::from_value(&Value::map([("a", Value::String("x".to_owned()))])),
        None
    );
    assert_eq!(
        BTreeMap::<String, i32>::from_value(&Value::List(Vec::new())),
        None
    );
    assert_eq!(
        Vec::<String>::from_value(&Value::Path(Path::from(["a", "b"]))),
        None
    );
    assert_eq!(
        Path::from_value(&Value::List(vec![Value::String("a".to_owned())])),
        None
    );
}

#[test]
fn optional_conversions_preserve_null_and_nested_optionals() {
    roundtrip(Some(3i32), Value::Integer(3));
    roundtrip(None::<i32>, Value::Null);
    roundtrip(Some(None::<i32>), Value::Null);
    roundtrip(Some(Some(3i32)), Value::Integer(3));
    assert_eq!(Option::<i32>::from_value(&Value::Null), Some(None));
    assert_eq!(
        Option::<i32>::from_value(&Value::String("a".to_owned())),
        None
    );
    assert_eq!(
        Option::<Value>::from_value(&Value::Null),
        Some(Some(Value::Null))
    );
    assert_eq!(
        Option::<Option<i32>>::from_value(&Value::Null),
        Some(Some(None))
    );
}

#[test]
fn timestamp_conversion_rejects_non_finite_seconds() {
    assert_eq!(
        Timestamp::from_value(&Value::Integer(10)),
        Some(Timestamp::from_unix_micros(10_000_000))
    );
    assert_eq!(
        Timestamp::from_value(&Value::Double(10.5)),
        Some(Timestamp::from_unix_micros(10_500_000))
    );
    for value in [f64::INFINITY, f64::NEG_INFINITY, f64::NAN] {
        assert_eq!(Timestamp::from_value(&Value::Double(value)), None);
    }
    assert_eq!(
        Timestamp::from_value(&Value::String("now".to_owned())),
        None
    );
}

#[derive(Clone, Debug, PartialEq)]
struct Robot {
    name: String,
    x: i64,
    y: i64,
}

impl ValueConvertible for Robot {
    fn from_value(value: &Value) -> Option<Self> {
        let values = match value {
            Value::Map(values) => values,
            _ => return None,
        };
        Some(Self {
            name: String::from_value(values.get("name")?)?,
            x: i64::from_value(values.get("x")?)?,
            y: i64::from_value(values.get("y")?)?,
        })
    }

    fn to_value(&self) -> Result<Value, ConversionError> {
        Ok(Value::map([
            ("name", self.name.to_value()?),
            ("x", self.x.to_value()?),
            ("y", self.y.to_value()?),
        ]))
    }
}

impl SampleTreeConvertible for Robot {
    fn from_tree(tree: &SampleTree) -> Option<Self> {
        Some(Self {
            name: tree.children.get("name")?.newest_value_as()?,
            x: tree.children.get("x")?.newest_value_as()?,
            y: tree.children.get("y")?.newest_value_as()?,
        })
    }

    fn to_tree(&self) -> Result<SampleTree, ConversionError> {
        Ok(SampleTree::new(
            Vec::new(),
            BTreeMap::from([
                (
                    "name".to_owned(),
                    SampleTree::of_value(self.name.clone(), None),
                ),
                ("x".to_owned(), SampleTree::of_value(self.x, None)),
                ("y".to_owned(), SampleTree::of_value(self.y, None)),
            ]),
        ))
    }
}

#[test]
fn custom_types_can_use_independent_value_and_tree_representations() {
    let robot = Robot {
        name: "R2".to_owned(),
        x: 1,
        y: 2,
    };
    let value = robot.to_value().unwrap();
    assert!(matches!(value, Value::Map(_)));
    assert_eq!(Robot::from_value(&value), Some(robot.clone()));

    let tree = robot.to_tree().unwrap();
    assert!(tree.samples.is_empty());
    assert_eq!(tree.children["x"].newest_value(), Some(&Value::Integer(1)));
    assert_eq!(tree.children["y"].newest_value(), Some(&Value::Integer(2)));
    assert_eq!(Robot::from_tree(&tree), Some(robot.clone()));
    assert_eq!(Robot::from_tree(&SampleTree::of_value(value, None)), None);

    let mut invalid = tree;
    invalid.children.insert(
        "x".to_owned(),
        SampleTree::of_value(Value::String("bad".to_owned()), None),
    );
    assert_eq!(Robot::from_tree(&invalid), None);
}

#[test]
fn sample_and_tree_helpers_convert_and_stamp_values() {
    let time = Timestamp::from_unix_micros(1_000_000);
    let sample = Sample::try_new(42u8, Some(time)).unwrap();
    assert_eq!(sample.value_as::<i64>(), Some(42));
    assert_eq!(sample.value_as::<String>(), None);
    let tree = SampleTree::try_of_value(42u8, Some(time)).unwrap();
    assert_eq!(tree.newest_value_as::<u8>(), Some(42));

    let mut history = SampleTree::new(
        vec![
            Sample::new(Value::Integer(1), Some(Timestamp::from_unix_micros(1))),
            Sample::new(Value::Integer(3), Some(Timestamp::from_unix_micros(3))),
            Sample::new(Value::Integer(2), Some(Timestamp::from_unix_micros(2))),
        ],
        BTreeMap::from([(
            "child".to_owned(),
            SampleTree::of_value(Value::Integer(5), None),
        )]),
    );
    assert_eq!(history.newest_value(), Some(&Value::Integer(3)));
    history.insert_sample(Sample::new(Value::Integer(4), None));
    assert_eq!(history.newest_value(), Some(&Value::Integer(4)));

    let stamped = history.with_timestamp(time);
    assert_eq!(
        stamped.samples[0].timestamp,
        Some(Timestamp::from_unix_micros(1))
    );
    assert_eq!(
        stamped.samples[1].timestamp,
        Some(Timestamp::from_unix_micros(3))
    );
    assert_eq!(
        stamped.samples[2].timestamp,
        Some(Timestamp::from_unix_micros(2))
    );
    assert_eq!(stamped.samples[3].timestamp, Some(time));
    assert_eq!(stamped.children["child"].samples[0].timestamp, Some(time));
}

#[test]
fn sample_tree_merge_accepts_convertible_values_and_plain_trees() {
    let robot = Robot {
        name: "R2".to_owned(),
        x: 1,
        y: 2,
    };
    let mut target = SampleTree::empty();
    target.merge_convertible(&robot).unwrap();
    assert_eq!(target.total_samples(), 3);
    target
        .merge_convertible_at_path(&robot, &Path::from(["robot"]))
        .unwrap();
    assert_eq!(target.children["robot"].total_samples(), 3);

    let plain = SampleTree::of_value(Value::Integer(7), None);
    assert_eq!(SampleTree::from_tree(&plain), Some(plain.clone()));
    assert_eq!(plain.to_tree().unwrap(), plain);
    target.merge_convertible(&plain).unwrap();
    assert_eq!(target.newest_value(), Some(&Value::Integer(7)));

    let mut unchanged = SampleTree::empty();
    assert!(unchanged.merge_convertible(&u64::MAX).is_err());
    assert_eq!(unchanged.total_samples(), 0);
}
