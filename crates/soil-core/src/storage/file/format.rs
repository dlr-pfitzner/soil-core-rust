use std::sync::Arc;

use bytes::{Bytes, BytesMut};

use crate::encoding::{BinaryEncoding, ValueEncoding};
use crate::storage::StorageError;
use crate::{Sample, Timestamp, Value};

pub(crate) const REFERENCE_DATE_SECONDS: f64 = 978_307_200.0;
pub(crate) const BINARY_SAMPLE_FILE_NAME: &str = "samples.bin";
pub(crate) const TEXT_SAMPLE_FILE_NAME: &str = "samples.txt";
const HEADER_LEN: usize = 12;

pub(crate) fn required_timestamp(sample: &Sample) -> Result<Timestamp, StorageError> {
    sample.timestamp.ok_or_else(|| {
        StorageError::InvalidData("cannot encode a sample without a timestamp".to_owned())
    })
}

fn file_seconds(timestamp: Timestamp) -> f64 {
    timestamp.as_unix_seconds() - REFERENCE_DATE_SECONDS
}

fn timestamp_from_file_seconds(seconds: f64) -> Result<Timestamp, StorageError> {
    Timestamp::from_unix_seconds(seconds + REFERENCE_DATE_SECONDS)
        .map_err(|error| StorageError::Codec(error.to_string()))
}

pub trait SampleFileFormat: Send + Sync {
    fn file_name(&self) -> &str;

    fn encode_sample(&self, sample: &Sample) -> Result<Bytes, StorageError>;

    fn encode_samples(&self, samples: &[Sample]) -> Result<Bytes, StorageError> {
        let mut encoded = BytesMut::new();
        for sample in samples {
            encoded.extend_from_slice(&self.encode_sample(sample)?);
        }
        Ok(encoded.freeze())
    }

    fn decode_samples(&self, data: Bytes) -> Result<Vec<Sample>, StorageError>;

    fn roundtrip_sample(&self, sample: &Sample) -> Result<(Sample, Bytes), StorageError> {
        let encoded = self.encode_sample(sample)?;
        let mut decoded = self.decode_samples(encoded.clone())?;
        if decoded.len() != 1 {
            return Err(StorageError::InvalidData(
                "encoded sample did not decode to exactly one sample".to_owned(),
            ));
        }
        Ok((decoded.remove(0), encoded))
    }
}

enum FileValueEncoding {
    Binary(BinaryEncoding),
    Custom(Arc<dyn ValueEncoding>),
}

impl FileValueEncoding {
    fn encode_value(&self, value: &Value) -> Result<Bytes, crate::encoding::EncodeError> {
        match self {
            Self::Binary(encoding) => encoding.encode_value(value),
            Self::Custom(encoding) => encoding.encode_value(value),
        }
    }

    fn decode_value(&self, data: Bytes) -> Result<Value, crate::encoding::DecodeError> {
        match self {
            Self::Binary(encoding) => encoding.decode_value(data),
            Self::Custom(encoding) => encoding.decode_value(data),
        }
    }

    fn is_binary(&self) -> bool {
        matches!(self, Self::Binary(_))
    }
}

pub struct BinarySampleFileFormat {
    encoding: FileValueEncoding,
    file_name: String,
}

impl Default for BinarySampleFileFormat {
    fn default() -> Self {
        Self::new()
    }
}

impl BinarySampleFileFormat {
    pub fn new() -> Self {
        Self::with_file_name(BINARY_SAMPLE_FILE_NAME)
    }

    pub fn with_file_name(file_name: impl Into<String>) -> Self {
        Self {
            encoding: FileValueEncoding::Binary(BinaryEncoding::default()),
            file_name: file_name.into(),
        }
    }

    pub fn with_value_encoding(value_encoding: Arc<dyn ValueEncoding>) -> Self {
        Self::with_value_encoding_and_file_name(value_encoding, BINARY_SAMPLE_FILE_NAME)
    }

    pub fn with_value_encoding_and_file_name(
        value_encoding: Arc<dyn ValueEncoding>,
        file_name: impl Into<String>,
    ) -> Self {
        Self {
            encoding: FileValueEncoding::Custom(value_encoding),
            file_name: file_name.into(),
        }
    }

    pub fn file_name(&self) -> &str {
        &self.file_name
    }

    pub fn encode_sample(&self, sample: &Sample) -> Result<Bytes, StorageError> {
        let timestamp = required_timestamp(sample)?;
        let value = self
            .encoding
            .encode_value(&sample.value)
            .map_err(|error| StorageError::Codec(error.to_string()))?;
        let count = u32::try_from(value.len()).map_err(|_| {
            StorageError::InvalidData("encoded value exceeds the 32-bit file length".to_owned())
        })?;
        let seconds = file_seconds(timestamp);
        let mut encoded = BytesMut::with_capacity(HEADER_LEN + value.len());
        encoded.extend_from_slice(&seconds.to_le_bytes());
        encoded.extend_from_slice(&count.to_le_bytes());
        encoded.extend_from_slice(&value);
        Ok(encoded.freeze())
    }

    pub fn decode_samples(&self, data: Bytes) -> Result<Vec<Sample>, StorageError> {
        let mut samples = Vec::new();
        let mut index = 0;
        while index < data.len() {
            if data.len() - index < HEADER_LEN {
                return Err(StorageError::InvalidData(
                    "sample file ends within a header".to_owned(),
                ));
            }
            let mut time_bytes = [0; 8];
            time_bytes.copy_from_slice(&data[index..index + 8]);
            let mut count_bytes = [0; 4];
            count_bytes.copy_from_slice(&data[index + 8..index + HEADER_LEN]);
            let seconds = f64::from_le_bytes(time_bytes);
            let count = u32::from_le_bytes(count_bytes) as usize;
            index += HEADER_LEN;
            let end = index.checked_add(count).ok_or_else(|| {
                StorageError::InvalidData("sample length overflows the file length".to_owned())
            })?;
            if end > data.len() {
                return Err(StorageError::InvalidData(
                    "sample file ends within a value".to_owned(),
                ));
            }
            let value = self
                .encoding
                .decode_value(data.slice(index..end))
                .map_err(|error| StorageError::Codec(error.to_string()))?;
            let timestamp = timestamp_from_file_seconds(seconds)?;
            samples.push(Sample::new(value, Some(timestamp)));
            index = end;
        }
        Ok(samples)
    }

    pub(crate) fn roundtrip_sample(
        &self,
        sample: &Sample,
    ) -> Result<(Sample, Bytes), StorageError> {
        let encoded = self.encode_sample(sample)?;
        if self.encoding.is_binary()
            && matches!(
                &sample.value,
                Value::Null
                    | Value::Integer(_)
                    | Value::Double(_)
                    | Value::String(_)
                    | Value::Data(_)
                    | Value::Path(_)
            )
        {
            let timestamp = timestamp_from_file_seconds(file_seconds(required_timestamp(sample)?))?;
            return Ok((Sample::new(sample.value.clone(), Some(timestamp)), encoded));
        }
        let mut decoded = self.decode_samples(encoded.clone())?;
        if decoded.len() != 1 {
            return Err(StorageError::InvalidData(
                "encoded sample did not decode to exactly one sample".to_owned(),
            ));
        }
        Ok((decoded.remove(0), encoded))
    }
}

impl SampleFileFormat for BinarySampleFileFormat {
    fn file_name(&self) -> &str {
        BinarySampleFileFormat::file_name(self)
    }

    fn encode_sample(&self, sample: &Sample) -> Result<Bytes, StorageError> {
        BinarySampleFileFormat::encode_sample(self, sample)
    }

    fn decode_samples(&self, data: Bytes) -> Result<Vec<Sample>, StorageError> {
        BinarySampleFileFormat::decode_samples(self, data)
    }

    fn roundtrip_sample(&self, sample: &Sample) -> Result<(Sample, Bytes), StorageError> {
        BinarySampleFileFormat::roundtrip_sample(self, sample)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::Arc;

    use bytes::Bytes;

    use super::BinarySampleFileFormat;
    use crate::encoding::JsonEncoding;
    use crate::{Path, Sample, Timestamp, Value};

    fn time(seconds: f64) -> Timestamp {
        Timestamp::from_unix_seconds(seconds).unwrap()
    }

    fn decoding_roundtrip(format: &BinarySampleFileFormat, sample: &Sample) -> (Sample, Bytes) {
        let encoded = format.encode_sample(sample).unwrap();
        let mut decoded = format.decode_samples(encoded.clone()).unwrap();
        assert_eq!(decoded.len(), 1);
        (decoded.remove(0), encoded)
    }

    #[test]
    fn binary_format_matches_python_and_swift() {
        let format = BinarySampleFileFormat::new();
        let sample = Sample::new(Value::Integer(5), Some(time(978_307_201.5)));
        let encoded = format.encode_sample(&sample).unwrap();
        assert_eq!(
            encoded.as_ref(),
            &hex::decode("000000000000f83f02000000010a").unwrap()
        );
        assert_eq!(format.decode_samples(encoded).unwrap(), vec![sample]);
    }

    #[test]
    fn concatenated_samples_round_trip_all_value_types() {
        let format = BinarySampleFileFormat::new();
        let values = vec![
            Value::Null,
            Value::Integer(-5),
            Value::Double(1.5),
            Value::String("two\nlines 🌱".to_owned()),
            Value::Data(Bytes::from_static(&[0, 255])),
            Value::Path(Path::from(["a", "b"])),
            Value::List(vec![Value::Integer(1), Value::from("x")]),
            Value::map([("b", Value::Integer(2)), ("a", Value::List(Vec::new()))]),
        ];
        let samples: Vec<Sample> = values
            .into_iter()
            .enumerate()
            .map(|(index, value)| Sample::new(value, Some(time(1000.0 + index as f64))))
            .collect();
        let encoded: Bytes = samples
            .iter()
            .map(|sample| format.encode_sample(sample).unwrap())
            .collect::<Vec<Bytes>>()
            .concat()
            .into();
        assert_eq!(format.decode_samples(encoded).unwrap(), samples);
    }

    #[test]
    fn direct_roundtrip_matches_decoding_for_primitive_values() {
        let format = BinarySampleFileFormat::new();
        let values = vec![
            Value::Null,
            Value::Integer(-5),
            Value::Double(1.5),
            Value::String("two\nlines 🌱".to_owned()),
            Value::Data(Bytes::from_static(&[0, 255])),
            Value::Path(Path::from(["a", "b"])),
        ];
        let timestamps = [
            Timestamp::MIN_UNIX_MICROS,
            -1,
            0,
            1_700_000_000_000_001,
            Timestamp::MAX_UNIX_MICROS,
        ];

        for value in values {
            for micros in timestamps {
                let sample = Sample::new(value.clone(), Some(Timestamp::from_unix_micros(micros)));
                assert_eq!(
                    format.roundtrip_sample(&sample).unwrap(),
                    decoding_roundtrip(&format, &sample),
                    "value={value:?}, micros={micros}"
                );
            }
        }
    }

    #[test]
    fn direct_roundtrip_preserves_double_bits() {
        let format = BinarySampleFileFormat::new();
        let bits = [
            0,
            1 << 63,
            f64::NAN.to_bits(),
            f64::INFINITY.to_bits(),
            f64::NEG_INFINITY.to_bits(),
            0x7ff8_0000_0000_0001,
        ];

        for bits in bits {
            let sample = Sample::new(
                Value::Double(f64::from_bits(bits)),
                Some(Timestamp::from_unix_micros(1_700_000_000_000_001)),
            );
            let (actual, actual_encoded) = format.roundtrip_sample(&sample).unwrap();
            let (expected, expected_encoded) = decoding_roundtrip(&format, &sample);
            let Value::Double(actual) = actual.value else {
                panic!("double roundtrip changed the value type");
            };
            let Value::Double(expected) = expected.value else {
                panic!("double reference roundtrip changed the value type");
            };
            assert_eq!(actual.to_bits(), bits);
            assert_eq!(actual.to_bits(), expected.to_bits());
            assert_eq!(actual_encoded, expected_encoded);
        }
    }

    #[test]
    fn roundtrip_normalizes_nested_map_names() {
        let format = BinarySampleFileFormat::new();
        let sample = Sample::new(
            Value::Map(BTreeMap::from([(
                "e\u{301}".to_owned(),
                Value::List(vec![Value::Map(BTreeMap::from([(
                    "inner-e\u{301}".to_owned(),
                    Value::Integer(2),
                )]))]),
            )])),
            Some(time(1000.0)),
        );
        let (decoded, _) = format.roundtrip_sample(&sample).unwrap();
        let expected = Sample::new(
            Value::map([(
                "\u{e9}",
                Value::List(vec![Value::map([("inner-\u{e9}", Value::Integer(2))])]),
            )]),
            sample.timestamp,
        );
        assert_eq!(decoded, expected);
    }

    #[test]
    fn custom_value_encoding_is_always_decoded() {
        let format = BinarySampleFileFormat::with_value_encoding(Arc::new(JsonEncoding::new()));
        let sample = Sample::new(Value::Integer(5), Some(time(978_307_201.5)));
        let encoded = format.encode_sample(&sample).unwrap();
        assert_eq!(&encoded[12..], br#"["integer",5]"#);
        assert_eq!(format.decode_samples(encoded).unwrap(), vec![sample]);

        let sample = Sample::new(
            Value::Double(f64::from_bits(0x7ff8_0000_0000_0001)),
            Some(time(1000.0)),
        );
        let (actual, _) = format.roundtrip_sample(&sample).unwrap();
        let (expected, _) = decoding_roundtrip(&format, &sample);
        assert_eq!(actual.timestamp, expected.timestamp);
        let Value::Double(actual) = actual.value else {
            panic!("double roundtrip changed the value type");
        };
        let Value::Double(expected) = expected.value else {
            panic!("double reference roundtrip changed the value type");
        };
        assert_eq!(actual.to_bits(), expected.to_bits());
        assert_ne!(actual.to_bits(), 0x7ff8_0000_0000_0001);
    }

    #[test]
    fn truncation_and_non_finite_timestamps_are_rejected() {
        let format = BinarySampleFileFormat::new();
        let encoded = format
            .encode_sample(&Sample::new(Value::Integer(1), Some(time(1000.0))))
            .unwrap();
        assert!(format.decode_samples(Bytes::new()).unwrap().is_empty());
        for end in 1..encoded.len() {
            assert!(
                format.decode_samples(encoded.slice(0..end)).is_err(),
                "accepted prefix of length {end}"
            );
        }
        let mut non_finite = encoded.to_vec();
        non_finite[..8].copy_from_slice(&f64::NAN.to_le_bytes());
        assert!(format.decode_samples(non_finite.into()).is_err());
        assert!(
            format
                .encode_sample(&Sample::new(Value::Integer(1), None))
                .is_err()
        );
    }

    #[test]
    fn roundtrip_normalizes_timestamp_precision() {
        let format = BinarySampleFileFormat::new();
        let sample = Sample::new(
            Value::Integer(1),
            Some(Timestamp::from_unix_micros(1_700_000_000_000_001)),
        );
        let (decoded, encoded) = format.roundtrip_sample(&sample).unwrap();
        let (decoded_again, encoded_again) = format.roundtrip_sample(&decoded).unwrap();
        assert_eq!(decoded_again, decoded);
        assert_eq!(encoded_again, encoded);
    }
}
