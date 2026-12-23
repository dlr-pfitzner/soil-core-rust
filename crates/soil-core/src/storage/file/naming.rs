use crate::data::normalize_name;
use crate::storage::StorageError;

const HEX_DIGITS: &[u8; 16] = b"0123456789ABCDEF";

pub(crate) fn directory_name(component: &str) -> Result<String, StorageError> {
    if component.is_empty() {
        return Ok("%".to_owned());
    }
    let mut name = String::with_capacity(component.len());
    for byte in component.bytes() {
        match byte {
            b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' => name.push(char::from(byte)),
            b'A'..=b'Z' => {
                name.push('^');
                name.push(char::from(byte + 32));
            }
            _ => {
                name.push('%');
                name.push(char::from(HEX_DIGITS[(byte >> 4) as usize]));
                name.push(char::from(HEX_DIGITS[(byte & 0x0f) as usize]));
            }
        }
    }
    if name.len() > 255 {
        return Err(StorageError::InvalidData(format!(
            "escaped directory name exceeds 255 bytes for component {component:?}"
        )));
    }
    Ok(name)
}

pub(crate) fn component_for_directory_name(name: &str) -> Option<String> {
    if name == "%" {
        return Some(String::new());
    }
    if !name.is_ascii() {
        return None;
    }
    let bytes = name.as_bytes();
    let mut component = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        match bytes[index] {
            byte @ (b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_') => {
                component.push(byte);
                index += 1;
            }
            b'^' => {
                let lowercase = *bytes.get(index + 1)?;
                if !lowercase.is_ascii_lowercase() {
                    return None;
                }
                component.push(lowercase - 32);
                index += 2;
            }
            b'%' => {
                let high = hex_value(*bytes.get(index + 1)?)?;
                let low = hex_value(*bytes.get(index + 2)?)?;
                component.push((high << 4) | low);
                index += 3;
            }
            _ => return None,
        }
    }
    let component = String::from_utf8(component).ok()?;
    let component = normalize_name(&component);
    (directory_name(&component).ok()? == name).then_some(component)
}

fn hex_value(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

pub(crate) fn segment_key(name: &str) -> Option<i128> {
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
    let key = seconds * 1000 + milliseconds;
    let key = if negative { -key } else { key };
    (segment_file_name(key) == name).then_some(key)
}

fn segment_file_name(key: i128) -> String {
    let negative = key < 0;
    let absolute = key.abs();
    let seconds = absolute / 1000;
    let milliseconds = absolute % 1000;
    format!(
        "samples-{}{seconds}.{milliseconds:03}.bin",
        if negative { "-" } else { "" }
    )
}

#[cfg(test)]
mod tests {
    use super::{component_for_directory_name, directory_name, segment_key};

    #[test]
    fn special_components_match_python_and_swift() {
        let components = [
            "",
            ".",
            "..",
            "samples.bin",
            "samples.txt",
            "a/b",
            "a\\b",
            "A",
            "a",
            "^a",
            "%",
            "%61",
            "Grüße 🌱",
            "with space",
        ];
        for component in components {
            let name = directory_name(component).unwrap();
            assert_eq!(
                component_for_directory_name(&name).as_deref(),
                Some(component)
            );
        }
        assert_eq!(directory_name("Room").unwrap(), "^room");
        assert_eq!(directory_name("Light.Level").unwrap(), "^light%2E^level");
        assert_eq!(directory_name("%").unwrap(), "%25");
        assert_eq!(directory_name("").unwrap(), "%");
    }

    #[test]
    fn non_canonical_directory_names_are_rejected() {
        for name in [
            "",
            "Invalid",
            "%61",
            "^",
            "^1",
            "%2g",
            "%ff",
            "samples.bin",
            "Grüße",
        ] {
            assert_eq!(component_for_directory_name(name), None, "{name}");
        }
        let decomposed = directory_name("e\u{301}").unwrap();
        assert_eq!(component_for_directory_name(&decomposed), None);
        let composed = directory_name("é").unwrap();
        assert_eq!(
            component_for_directory_name(&composed).as_deref(),
            Some("é")
        );
        assert!(directory_name(&"x".repeat(255)).is_ok());
        assert!(directory_name(&"x".repeat(256)).is_err());
    }

    #[test]
    fn segmented_sample_file_names_are_recognized_canonically() {
        assert_eq!(
            segment_key("samples-1764240002.250.bin"),
            Some(1_764_240_002_250)
        );
        assert_eq!(segment_key("samples--1.001.bin"), Some(-1001));
        assert_eq!(segment_key("samples-0.000.bin"), Some(0));
        for name in [
            "samples.bin",
            "samples-01.000.bin",
            "samples--0.000.bin",
            "samples-1.00.bin",
            "samples-notes.bin",
            "other-1.000.bin",
        ] {
            assert_eq!(segment_key(name), None, "{name}");
        }
    }
}
