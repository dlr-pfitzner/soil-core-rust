use bytes::{Bytes, BytesMut};

use crate::encoding::BinaryEncoding;
use crate::storage::StorageError;
use crate::{Sample, Timestamp};

pub(crate) const REFERENCE_DATE_SECONDS: f64 = 978_307_200.0;
const HEADER_LEN: usize = 12;

pub(crate) struct BinarySampleFileFormat {
    encoding: BinaryEncoding,
}

impl Default for BinarySampleFileFormat {
    fn default() -> Self {
        Self::new()
    }
}

impl BinarySampleFileFormat {
    pub(crate) fn new() -> Self {
        Self {
            encoding: BinaryEncoding::default(),
        }
    }

    pub(crate) fn encode_sample(&self, sample: &Sample) -> Result<Bytes, StorageError> {
        let timestamp = sample.timestamp.ok_or_else(|| {
            StorageError::InvalidData("cannot encode a sample without a timestamp".to_owned())
        })?;
        let value = self
            .encoding
            .encode_value(&sample.value)
            .map_err(|error| StorageError::Codec(error.to_string()))?;
        let count = u32::try_from(value.len()).map_err(|_| {
            StorageError::InvalidData("encoded value exceeds the 32-bit file length".to_owned())
        })?;
        let seconds = timestamp.as_unix_seconds() - REFERENCE_DATE_SECONDS;
        let mut encoded = BytesMut::with_capacity(HEADER_LEN + value.len());
        encoded.extend_from_slice(&seconds.to_le_bytes());
        encoded.extend_from_slice(&count.to_le_bytes());
        encoded.extend_from_slice(&value);
        Ok(encoded.freeze())
    }

    pub(crate) fn decode_samples(&self, data: Bytes) -> Result<Vec<Sample>, StorageError> {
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
            let seconds = f64::from_le_bytes(time_bytes) + REFERENCE_DATE_SECONDS;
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
            let timestamp = Timestamp::from_unix_seconds(seconds)
                .map_err(|error| StorageError::Codec(error.to_string()))?;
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
        let mut decoded = self.decode_samples(encoded.clone())?;
        if decoded.len() != 1 {
            return Err(StorageError::InvalidData(
                "encoded sample did not decode to exactly one sample".to_owned(),
            ));
        }
        Ok((decoded.remove(0), encoded))
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::BinarySampleFileFormat;
    use crate::{Path, Sample, Timestamp, Value};

    fn time(seconds: f64) -> Timestamp {
        Timestamp::from_unix_seconds(seconds).unwrap()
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
