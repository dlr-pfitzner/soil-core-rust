use crate::data::normalize_name;
use crate::storage::StorageError;

const HEX_DIGITS: &[u8; 16] = b"0123456789ABCDEF";

pub trait FileNaming: Send + Sync {
    fn directory_name(&self, component: &str) -> Result<String, StorageError>;
    fn component_for_directory_name(&self, name: &str) -> Option<String>;
}

#[derive(Clone, Debug)]
pub struct EscapedFileNaming {
    escape_uppercase_letters: bool,
    preserve_extension: bool,
}

impl EscapedFileNaming {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_options(escape_uppercase_letters: bool, preserve_extension: bool) -> Self {
        Self {
            escape_uppercase_letters,
            preserve_extension,
        }
    }

    fn encode(&self, component: &str) -> Result<String, StorageError> {
        if component.is_empty() {
            return Ok("%".to_owned());
        }
        let (stem, extension) = if self.preserve_extension {
            split_extension(component).unwrap_or((component, ""))
        } else {
            (component, "")
        };
        let mut name = String::with_capacity(component.len());
        for byte in stem.bytes() {
            match byte {
                b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' => name.push(char::from(byte)),
                b'A'..=b'Z' if !self.escape_uppercase_letters => name.push(char::from(byte)),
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
        name.push_str(extension);
        if name.len() > 255 {
            return Err(StorageError::InvalidData(format!(
                "escaped directory name exceeds 255 bytes for component {component:?}"
            )));
        }
        Ok(name)
    }

    fn decode(&self, name: &str) -> Option<String> {
        if name == "%" {
            return Some(String::new());
        }
        if !name.is_ascii() {
            return None;
        }
        let (stem, extension) = if self.preserve_extension {
            split_extension(name).unwrap_or((name, ""))
        } else {
            (name, "")
        };
        let bytes = stem.as_bytes();
        let mut component = Vec::with_capacity(bytes.len());
        let mut index = 0;
        while index < bytes.len() {
            match bytes[index] {
                byte @ (b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_') => {
                    component.push(byte);
                    index += 1;
                }
                byte @ b'A'..=b'Z' if !self.escape_uppercase_letters => {
                    component.push(byte);
                    index += 1;
                }
                b'^' if self.escape_uppercase_letters => {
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
        let mut component = String::from_utf8(component).ok()?;
        component.push_str(extension);
        let component = normalize_name(&component);
        (self.encode(&component).ok()? == name).then_some(component)
    }
}

impl Default for EscapedFileNaming {
    fn default() -> Self {
        Self {
            escape_uppercase_letters: true,
            preserve_extension: false,
        }
    }
}

impl FileNaming for EscapedFileNaming {
    fn directory_name(&self, component: &str) -> Result<String, StorageError> {
        self.encode(component)
    }

    fn component_for_directory_name(&self, name: &str) -> Option<String> {
        self.decode(name)
    }
}

#[derive(Clone, Copy, Debug, Default)]
pub struct PlainFileNaming;

impl PlainFileNaming {
    pub fn new() -> Self {
        Self
    }
}

impl FileNaming for PlainFileNaming {
    fn directory_name(&self, component: &str) -> Result<String, StorageError> {
        Ok(component.to_owned())
    }

    fn component_for_directory_name(&self, name: &str) -> Option<String> {
        Some(name.to_owned())
    }
}

fn split_extension(name: &str) -> Option<(&str, &str)> {
    let index = name.rfind('.')?;
    if index == 0 {
        return None;
    }
    let extension = &name[index..];
    let valid_length = (2..=17).contains(&extension.len());
    let valid_characters = extension[1..]
        .bytes()
        .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit());
    (valid_length && valid_characters).then_some((&name[..index], extension))
}

#[cfg(test)]
pub(crate) fn directory_name(component: &str) -> Result<String, StorageError> {
    EscapedFileNaming::default().encode(component)
}

#[cfg(test)]
pub(crate) fn component_for_directory_name(name: &str) -> Option<String> {
    EscapedFileNaming::default().decode(name)
}

fn hex_value(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::{
        EscapedFileNaming, FileNaming, PlainFileNaming, component_for_directory_name,
        directory_name,
    };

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
            assert_eq!(component_for_directory_name(name), None);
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
    fn escaped_naming_options_match_python() {
        let naming = EscapedFileNaming::with_options(true, true);
        let cases = [
            ("Config.json", "^config.json"),
            ("a.tar.gz", "a%2Etar.gz"),
            ("Photo.PNG", "^photo%2E^p^n^g"),
            ("v1.2", "v1.2"),
            ("Name", "^name"),
            (".hidden", "%2Ehidden"),
            ("a.", "a%2E"),
            ("", "%"),
        ];
        for (component, expected) in cases {
            let encoded = naming.directory_name(component).unwrap();
            assert_eq!(encoded, expected);
            assert_eq!(
                naming.component_for_directory_name(&encoded).as_deref(),
                Some(component)
            );
        }

        let readable = EscapedFileNaming::with_options(false, false);
        assert_eq!(readable.directory_name("Room").unwrap(), "Room");
        assert_eq!(
            readable.component_for_directory_name("Room").as_deref(),
            Some("Room")
        );
        assert_eq!(readable.component_for_directory_name("^room"), None);
    }

    #[test]
    fn plain_naming_preserves_components() {
        let naming = PlainFileNaming::new();
        assert_eq!(naming.directory_name("Config.json").unwrap(), "Config.json");
        assert_eq!(
            naming
                .component_for_directory_name("Config.json")
                .as_deref(),
            Some("Config.json")
        );
    }
}
