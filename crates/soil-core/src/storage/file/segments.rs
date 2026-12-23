use std::fs;
use std::path::{Path as FilePath, PathBuf};

use super::format::REFERENCE_DATE_SECONDS;
use crate::Timestamp;
use crate::storage::StorageError;

pub(crate) const SAMPLE_FILE_NAME: &str = "samples.bin";

#[derive(Clone, Debug)]
pub(crate) struct Segment {
    pub(crate) key: Option<i128>,
    pub(crate) path: PathBuf,
}

impl Segment {
    pub(crate) fn new(directory: &FilePath, key: Option<i128>) -> Self {
        Self {
            key,
            path: directory.join(segment_file_name(key)),
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct SegmentBounds {
    pub(crate) lower: Option<i128>,
    pub(crate) upper: Option<i128>,
}

pub(crate) fn bounds(segments: &[Segment], index: usize) -> SegmentBounds {
    SegmentBounds {
        lower: segments[index].key,
        upper: segments.get(index + 1).and_then(|segment| segment.key),
    }
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct SampleRange {
    lower: Option<i128>,
    upper: Option<i128>,
}

impl SampleRange {
    pub(crate) fn new(start: Option<Timestamp>, end: Option<Timestamp>) -> Self {
        let (start, end) = match (start, end) {
            (Some(start), Some(end)) if start > end => (Some(end), Some(start)),
            _ => (start, end),
        };
        Self {
            lower: start.map(segment_key),
            upper: end.map(segment_key),
        }
    }

    pub(crate) fn overlaps(&self, bounds: SegmentBounds) -> bool {
        if self.upper.is_some() && bounds.lower.is_some() && self.upper < bounds.lower {
            return false;
        }
        self.lower.is_none() || bounds.upper.is_none() || self.lower < bounds.upper
    }

    pub(crate) fn covers(&self, bounds: SegmentBounds) -> bool {
        if self.lower.is_some() && (bounds.lower.is_none() || self.lower >= bounds.lower) {
            return false;
        }
        self.upper.is_none() || (bounds.upper.is_some() && self.upper >= bounds.upper)
    }
}

pub(crate) fn segment_key(timestamp: Timestamp) -> i128 {
    let seconds = timestamp.as_unix_seconds();
    let rounded = (seconds - REFERENCE_DATE_SECONDS) + REFERENCE_DATE_SECONDS;
    let milliseconds = (rounded * 1000.0).floor();
    milliseconds.clamp(i64::MIN as f64, i64::MAX as f64) as i128
}

pub(crate) fn segment_file_name(key: Option<i128>) -> String {
    let Some(key) = key else {
        return SAMPLE_FILE_NAME.to_owned();
    };
    let negative = key < 0;
    let absolute = key.abs();
    let seconds = absolute / 1000;
    let milliseconds = absolute % 1000;
    format!(
        "samples-{}{seconds}.{milliseconds:03}.bin",
        if negative { "-" } else { "" }
    )
}

pub(crate) fn segment_file_key(name: &str) -> Option<i128> {
    let rest = name.strip_prefix("samples-")?.strip_suffix(".bin")?;
    let (seconds, milliseconds) = rest.split_once('.')?;
    if milliseconds.len() != 3 || !milliseconds.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    let (negative, digits) = seconds
        .strip_prefix('-')
        .map_or((false, seconds), |digits| (true, digits));
    if digits.is_empty() || digits.len() > 16 || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    let seconds = digits.parse::<i128>().ok()?;
    let milliseconds = milliseconds.parse::<i128>().ok()?;
    let key = seconds.checked_mul(1000)?.checked_add(milliseconds)?;
    let key = if negative { -key } else { key };
    (segment_file_name(Some(key)) == name).then_some(key)
}

fn visit_segments(
    directory: &FilePath,
    mut visitor: impl FnMut(Option<i128>),
) -> Result<(), StorageError> {
    let entries = match fs::read_dir(directory) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error.into()),
    };
    for entry in entries {
        let entry = entry?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        let key = if name == SAMPLE_FILE_NAME {
            Some(None)
        } else {
            segment_file_key(name).map(Some)
        };
        if let Some(key) = key {
            visitor(key);
        }
    }
    Ok(())
}

pub(crate) fn segments(directory: &FilePath) -> Result<Vec<Segment>, StorageError> {
    let mut segments = Vec::new();
    visit_segments(directory, |key| segments.push(Segment::new(directory, key)))?;
    segments.sort_by_key(|segment| segment.key);
    Ok(segments)
}

pub(crate) fn newest_segment(directory: &FilePath) -> Result<Option<Segment>, StorageError> {
    let mut newest = None;
    visit_segments(directory, |key| {
        if newest.is_none_or(|current| key > current) {
            newest = Some(key);
        }
    })?;
    Ok(newest.map(|key| Segment::new(directory, key)))
}

#[cfg(test)]
mod tests {
    use std::fs;

    use super::super::test_support::TestDirectory;
    use super::{
        SampleRange, Segment, bounds, newest_segment, segment_file_key, segment_file_name,
        segment_key,
    };
    use crate::Timestamp;

    fn time(seconds: f64) -> Timestamp {
        Timestamp::from_unix_seconds(seconds).unwrap()
    }

    #[test]
    fn timestamp_keys_match_python() {
        for (seconds, expected) in [
            (1_764_240_000.25, 1_764_240_000_250),
            (1_764_240_000.000_05, 1_764_240_000_000),
            (1_764_240_000.000_99, 1_764_240_000_000),
            (1_764_240_000.001, 1_764_240_000_001),
            (-1.0005, -1001),
            (-0.00001, -1),
            (0.0, 0),
            (978_307_201.5, 978_307_201_500),
            (1_700_000_000.000_001, 1_700_000_000_000),
            (1_700_000_000.000_003, 1_700_000_000_000),
        ] {
            assert_eq!(segment_key(time(seconds)), expected, "{seconds}");
        }
        assert_eq!(
            segment_key(Timestamp::from_unix_micros(Timestamp::MIN_UNIX_MICROS)),
            -62_135_596_800_000
        );
        assert_eq!(
            segment_key(Timestamp::from_unix_micros(Timestamp::MAX_UNIX_MICROS)),
            253_402_300_800_000
        );
    }

    #[test]
    fn segmented_sample_file_names_are_recognized_canonically() {
        assert_eq!(
            segment_file_key("samples-1764240002.250.bin"),
            Some(1_764_240_002_250)
        );
        assert_eq!(segment_file_key("samples--1.001.bin"), Some(-1001));
        assert_eq!(segment_file_key("samples-0.000.bin"), Some(0));
        assert_eq!(segment_file_name(Some(-1001)), "samples--1.001.bin");
        assert_eq!(segment_file_name(None), "samples.bin");
        for name in [
            "samples.bin",
            "samples-01.000.bin",
            "samples--0.000.bin",
            "samples-1.00.bin",
            "samples-notes.bin",
            "other-1.000.bin",
        ] {
            assert_eq!(segment_file_key(name), None, "{name}");
        }
    }

    #[test]
    fn newest_segment_uses_keys_not_directory_order() {
        let temporary = TestDirectory::new();
        let directory = temporary.storage_directory();
        fs::create_dir_all(&directory).unwrap();
        for name in [
            "samples-2.000.bin",
            "samples.bin",
            "samples--1.001.bin",
            "samples-01.000.bin",
        ] {
            fs::write(directory.join(name), b"").unwrap();
        }

        assert_eq!(
            newest_segment(&directory)
                .unwrap()
                .map(|segment| segment.key),
            Some(Some(2000))
        );
        fs::remove_file(directory.join("samples-2.000.bin")).unwrap();
        assert_eq!(
            newest_segment(&directory)
                .unwrap()
                .map(|segment| segment.key),
            Some(Some(-1001))
        );
        fs::remove_file(directory.join("samples--1.001.bin")).unwrap();
        assert_eq!(
            newest_segment(&directory)
                .unwrap()
                .map(|segment| segment.key),
            Some(None)
        );
        fs::remove_file(directory.join("samples.bin")).unwrap();
        assert!(newest_segment(&directory).unwrap().is_none());
    }

    #[test]
    fn ranges_use_conservative_segment_bounds() {
        let segments = vec![
            Segment::new(std::path::Path::new("node"), None),
            Segment::new(std::path::Path::new("node"), Some(1000)),
            Segment::new(std::path::Path::new("node"), Some(2000)),
        ];
        assert_eq!(bounds(&segments, 0).upper, Some(1000));
        assert_eq!(bounds(&segments, 1).lower, Some(1000));
        assert_eq!(bounds(&segments, 1).upper, Some(2000));
        assert_eq!(bounds(&segments, 2).upper, None);
        let range = SampleRange::new(Some(time(1.0)), Some(time(2.0)));
        assert!(!range.overlaps(bounds(&segments, 0)));
        assert!(range.overlaps(bounds(&segments, 1)));
        assert!(range.overlaps(bounds(&segments, 2)));
        assert!(!range.covers(bounds(&segments, 1)));
        let covering = SampleRange::new(Some(time(0.5)), Some(time(2.0)));
        assert!(!covering.covers(bounds(&segments, 0)));
        assert!(covering.covers(bounds(&segments, 1)));
        assert!(!covering.covers(bounds(&segments, 2)));
        let all = SampleRange::new(None, None);
        assert!(all.covers(bounds(&segments, 0)));
        assert!(all.covers(bounds(&segments, 2)));
    }
}
