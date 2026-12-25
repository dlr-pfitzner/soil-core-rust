use std::sync::Arc;

use bytes::{Bytes, BytesMut};

use super::SampleFileFormat;
use super::format::{TEXT_SAMPLE_FILE_NAME, required_timestamp};
use crate::encoding::{JsonEncoding, ValueEncoding, format_float};
use crate::storage::StorageError;
use crate::{Sample, Timestamp};

pub struct TextSampleFileFormat {
    value_encoding: Arc<dyn ValueEncoding>,
    file_name: String,
}

impl Default for TextSampleFileFormat {
    fn default() -> Self {
        Self::new()
    }
}

impl TextSampleFileFormat {
    pub fn new() -> Self {
        Self::with_value_encoding(Arc::new(JsonEncoding::new()))
    }

    pub fn with_file_name(file_name: impl Into<String>) -> Self {
        Self::with_value_encoding_and_file_name(Arc::new(JsonEncoding::new()), file_name)
    }

    pub fn with_value_encoding(value_encoding: Arc<dyn ValueEncoding>) -> Self {
        Self::with_value_encoding_and_file_name(value_encoding, TEXT_SAMPLE_FILE_NAME)
    }

    pub fn with_value_encoding_and_file_name(
        value_encoding: Arc<dyn ValueEncoding>,
        file_name: impl Into<String>,
    ) -> Self {
        Self {
            value_encoding,
            file_name: file_name.into(),
        }
    }

    pub fn file_name(&self) -> &str {
        &self.file_name
    }

    pub fn encode_sample(&self, sample: &Sample) -> Result<Bytes, StorageError> {
        let timestamp = required_timestamp(sample)?;
        let value = self
            .value_encoding
            .encode_value(&sample.value)
            .map_err(|error| StorageError::Codec(error.to_string()))?;
        if value.contains(&b'\n') || value.contains(&b'\r') || std::str::from_utf8(&value).is_err()
        {
            return Err(StorageError::InvalidData(
                "the value encoding did not produce a single line of UTF-8 text".to_owned(),
            ));
        }
        let timestamp = format_float(timestamp.as_unix_seconds())
            .map_err(|error| StorageError::Codec(error.to_string()))?;
        let mut encoded = BytesMut::with_capacity(timestamp.len() + value.len() + 2);
        encoded.extend_from_slice(timestamp.as_bytes());
        encoded.extend_from_slice(b" ");
        encoded.extend_from_slice(&value);
        encoded.extend_from_slice(b"\n");
        Ok(encoded.freeze())
    }

    pub fn decode_samples(&self, data: Bytes) -> Result<Vec<Sample>, StorageError> {
        let mut samples = Vec::new();
        for (index, line) in data.split(|byte| *byte == b'\n').enumerate() {
            let line_number = index + 1;
            let line = if line.last() == Some(&b'\r') {
                &line[..line.len() - 1]
            } else {
                line
            };
            if line.iter().all(|byte| *byte == b' ') {
                continue;
            }
            let separator = line.iter().position(|byte| *byte == b' ').ok_or_else(|| {
                StorageError::InvalidData(format!(
                    "missing separator between timestamp and value in line {line_number}"
                ))
            })?;
            let timestamp = decode_timestamp(&line[..separator], line_number)?;
            let value = self
                .value_encoding
                .decode_value(Bytes::copy_from_slice(&line[separator + 1..]))
                .map_err(|error| {
                    StorageError::Codec(format!("invalid value in line {line_number}: {error}"))
                })?;
            samples.push(Sample::new(value, Some(timestamp)));
        }
        Ok(samples)
    }
}

impl SampleFileFormat for TextSampleFileFormat {
    fn file_name(&self) -> &str {
        TextSampleFileFormat::file_name(self)
    }

    fn encode_sample(&self, sample: &Sample) -> Result<Bytes, StorageError> {
        TextSampleFileFormat::encode_sample(self, sample)
    }

    fn decode_samples(&self, data: Bytes) -> Result<Vec<Sample>, StorageError> {
        TextSampleFileFormat::decode_samples(self, data)
    }
}

fn decode_timestamp(data: &[u8], line_number: usize) -> Result<Timestamp, StorageError> {
    let seconds = std::str::from_utf8(data)
        .ok()
        .and_then(|text| text.parse::<f64>().ok())
        .filter(|seconds| seconds.is_finite())
        .ok_or_else(|| {
            StorageError::InvalidData(format!("invalid timestamp in line {line_number}"))
        })?;
    Timestamp::from_unix_seconds(seconds).map_err(|error| StorageError::Codec(error.to_string()))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use bytes::Bytes;

    use super::TextSampleFileFormat;
    use crate::encoding::{BinaryEncoding, CompactJsonEncoding};
    use crate::storage::SampleFileFormat;
    use crate::{Path, Sample, Timestamp, Value};

    fn time(seconds: f64) -> Timestamp {
        Timestamp::from_unix_seconds(seconds).unwrap()
    }

    #[test]
    fn text_format_matches_the_reference() {
        let format = TextSampleFileFormat::new();
        let samples = vec![
            Sample::new(Value::Integer(5), Some(time(1_764_240_000.25))),
            Sample::new(Value::from("two\nlines"), Some(time(1_764_240_001.0))),
        ];
        let encoded = format.encode_samples(&samples).unwrap();
        assert_eq!(
            encoded,
            Bytes::from_static(
                b"1764240000.25 [\"integer\",5]\n1764240001.0 [\"string\",\"two\\nlines\"]\n",
            )
        );
        assert_eq!(format.decode_samples(encoded).unwrap(), samples);
        assert_eq!(format.file_name(), "samples.txt");
    }

    #[test]
    fn concatenated_samples_roundtrip_all_value_types() {
        let format = TextSampleFileFormat::new();
        let values = vec![
            Value::Null,
            Value::Integer(-5),
            Value::Double(1.5),
            Value::from("two\nlines 🌱"),
            Value::Data(Bytes::from_static(&[0, 255])),
            Value::Path(Path::from(["a", "b"])),
            Value::List(vec![Value::Integer(1), Value::from("x")]),
            Value::map([("b", Value::Integer(2)), ("a", Value::List(Vec::new()))]),
        ];
        let samples = values
            .into_iter()
            .enumerate()
            .map(|(index, value)| Sample::new(value, Some(time(1000.0 + index as f64))))
            .collect::<Vec<_>>();
        let encoded = format.encode_samples(&samples).unwrap();
        assert_eq!(format.decode_samples(encoded).unwrap(), samples);
    }

    #[test]
    fn edited_text_accepts_blank_lines_and_windows_line_endings() {
        let format = TextSampleFileFormat::new();
        let decoded = format
            .decode_samples(Bytes::from_static(
                b"\n1002 [\"integer\",2]\r\n   \n1001 [\"integer\",1]\n",
            ))
            .unwrap();
        assert_eq!(
            decoded
                .iter()
                .map(|sample| sample.value.clone())
                .collect::<Vec<_>>(),
            vec![Value::Integer(2), Value::Integer(1)]
        );
        assert_eq!(decoded[0].timestamp, Some(time(1002.0)));
        assert_eq!(decoded[1].timestamp, Some(time(1001.0)));
        assert!(format.decode_samples(Bytes::new()).unwrap().is_empty());
    }

    #[test]
    fn invalid_lines_and_timestamps_report_the_line_number() {
        let format = TextSampleFileFormat::new();
        for (text, line) in [
            ("\n1001", 2),
            ("1001 [\"integer\",1]\nnope [\"integer\",2]", 2),
            ("NaN [\"integer\",1]", 1),
            ("inf [\"integer\",1]", 1),
            ("-inf [\"integer\",1]", 1),
            ("1001", 1),
        ] {
            let error = format
                .decode_samples(Bytes::copy_from_slice(text.as_bytes()))
                .unwrap_err()
                .to_string();
            assert!(error.contains(&format!("line {line}")), "{error}");
        }
        assert!(
            format
                .decode_samples(Bytes::from_static(b"1001 not-json\n"))
                .is_err()
        );
        assert!(
            format
                .decode_samples(Bytes::from_static(b"\xff [\"integer\",1]\n"))
                .is_err()
        );
    }

    #[test]
    fn rejects_values_that_are_not_single_line_utf8() {
        let format = TextSampleFileFormat::with_value_encoding(Arc::new(BinaryEncoding::default()));
        let error = format
            .encode_sample(&Sample::new(Value::Integer(5), Some(time(1.0))))
            .unwrap_err();
        assert!(error.to_string().contains("single line"));
        assert!(
            format
                .encode_sample(&Sample::new(Value::Integer(5), None))
                .is_err()
        );
    }

    #[test]
    fn compact_json_uses_numeric_value_tags() {
        let format =
            TextSampleFileFormat::with_value_encoding(Arc::new(CompactJsonEncoding::new()));
        let encoded = format
            .encode_sample(&Sample::new(
                Value::Integer(5),
                Some(time(1_764_240_000.25)),
            ))
            .unwrap();
        assert_eq!(encoded, Bytes::from_static(b"1764240000.25 [1,5]\n"));
        assert_eq!(
            format.decode_samples(encoded).unwrap(),
            vec![Sample::new(Value::Integer(5), Some(time(1_764_240_000.25)),)]
        );
    }

    #[test]
    fn custom_file_names_and_timestamp_clamping_are_supported() {
        let format = TextSampleFileFormat::with_file_name("values.txt");
        assert_eq!(format.file_name(), "values.txt");
        let decoded = format
            .decode_samples(Bytes::from_static(b"1e300 [\"integer\",1]\n"))
            .unwrap();
        assert_eq!(
            decoded[0].timestamp.map(Timestamp::as_unix_micros),
            Some(Timestamp::MAX_UNIX_MICROS)
        );
    }
}
