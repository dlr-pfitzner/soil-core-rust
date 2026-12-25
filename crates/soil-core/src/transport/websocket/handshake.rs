use std::collections::hash_map::RandomState;
use std::hash::{BuildHasher, Hash, Hasher};
use std::sync::atomic::{AtomicU64, Ordering};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use crate::transport::TransportError;

const GUID: &str = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";
const MAX_HEADER_BYTES: usize = 16 * 1024;
static COUNTER: AtomicU64 = AtomicU64::new(0);

pub(super) fn normalize_path(path: Option<&str>) -> String {
    match path {
        None => "/".to_owned(),
        Some(path) => {
            let trimmed = path.trim_matches('/');
            if trimmed.is_empty() {
                "/".to_owned()
            } else {
                format!("/{trimmed}")
            }
        }
    }
}

pub(super) fn random_bytes<const N: usize>() -> [u8; N] {
    let mut output = [0u8; N];
    #[cfg(unix)]
    {
        use std::io::Read;
        if std::fs::File::open("/dev/urandom")
            .and_then(|mut file| file.read_exact(&mut output))
            .is_ok()
        {
            return output;
        }
    }
    let random = RandomState::new();
    for (index, chunk) in output.chunks_mut(8).enumerate() {
        let mut hasher = random.build_hasher();
        index.hash(&mut hasher);
        COUNTER.fetch_add(1, Ordering::Relaxed).hash(&mut hasher);
        let value = hasher.finish().to_le_bytes();
        chunk.copy_from_slice(&value[..chunk.len()]);
    }
    output
}

pub(super) fn base64_encode(data: &[u8]) -> String {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut output = String::with_capacity(data.len().div_ceil(3) * 4);
    for chunk in data.chunks(3) {
        let value = (u32::from(chunk[0]) << 16)
            | (u32::from(*chunk.get(1).unwrap_or(&0)) << 8)
            | u32::from(*chunk.get(2).unwrap_or(&0));
        output.push(ALPHABET[((value >> 18) & 63) as usize] as char);
        output.push(ALPHABET[((value >> 12) & 63) as usize] as char);
        output.push(if chunk.len() > 1 {
            ALPHABET[((value >> 6) & 63) as usize] as char
        } else {
            '='
        });
        output.push(if chunk.len() > 2 {
            ALPHABET[(value & 63) as usize] as char
        } else {
            '='
        });
    }
    output
}

fn base64_value(byte: u8) -> Option<u8> {
    match byte {
        b'A'..=b'Z' => Some(byte - b'A'),
        b'a'..=b'z' => Some(byte - b'a' + 26),
        b'0'..=b'9' => Some(byte - b'0' + 52),
        b'+' => Some(62),
        b'/' => Some(63),
        _ => None,
    }
}

fn base64_decode(data: &str) -> Option<Vec<u8>> {
    if data.len() % 4 != 0 {
        return None;
    }
    let mut output = Vec::with_capacity(data.len() / 4 * 3);
    for (index, chunk) in data.as_bytes().chunks(4).enumerate() {
        let last = index + 1 == data.len() / 4;
        let padding = chunk.iter().filter(|byte| **byte == b'=').count();
        if padding > 2 || (!last && padding > 0) || chunk[..4 - padding].contains(&b'=') {
            return None;
        }
        let mut values = [0u8; 4];
        for (index, byte) in chunk.iter().enumerate() {
            if *byte != b'=' {
                values[index] = base64_value(*byte)?;
            }
        }
        let value = (u32::from(values[0]) << 18)
            | (u32::from(values[1]) << 12)
            | (u32::from(values[2]) << 6)
            | u32::from(values[3]);
        output.push((value >> 16) as u8);
        if padding < 2 {
            output.push((value >> 8) as u8);
        }
        if padding == 0 {
            output.push(value as u8);
        }
    }
    Some(output)
}

fn sha1(data: &[u8]) -> [u8; 20] {
    let bit_length = (data.len() as u64).wrapping_mul(8);
    let mut padded = data.to_vec();
    padded.push(0x80);
    while padded.len() % 64 != 56 {
        padded.push(0);
    }
    padded.extend_from_slice(&bit_length.to_be_bytes());
    let mut state = [
        0x67452301u32,
        0xefcdab89,
        0x98badcfe,
        0x10325476,
        0xc3d2e1f0,
    ];
    for chunk in padded.chunks_exact(64) {
        let mut words = [0u32; 80];
        for (index, word) in words.iter_mut().take(16).enumerate() {
            *word = u32::from_be_bytes(
                chunk[index * 4..index * 4 + 4]
                    .try_into()
                    .expect("four-byte word"),
            );
        }
        for index in 16..80 {
            words[index] =
                (words[index - 3] ^ words[index - 8] ^ words[index - 14] ^ words[index - 16])
                    .rotate_left(1);
        }
        let [mut a, mut b, mut c, mut d, mut e] = state;
        for (index, word) in words.iter().enumerate() {
            let (function, constant) = match index {
                0..=19 => ((b & c) | ((!b) & d), 0x5a827999),
                20..=39 => (b ^ c ^ d, 0x6ed9eba1),
                40..=59 => ((b & c) | (b & d) | (c & d), 0x8f1bbcdc),
                _ => (b ^ c ^ d, 0xca62c1d6),
            };
            let temporary = a
                .rotate_left(5)
                .wrapping_add(function)
                .wrapping_add(e)
                .wrapping_add(constant)
                .wrapping_add(*word);
            e = d;
            d = c;
            c = b.rotate_left(30);
            b = a;
            a = temporary;
        }
        state[0] = state[0].wrapping_add(a);
        state[1] = state[1].wrapping_add(b);
        state[2] = state[2].wrapping_add(c);
        state[3] = state[3].wrapping_add(d);
        state[4] = state[4].wrapping_add(e);
    }
    let mut output = [0u8; 20];
    for (index, value) in state.iter().enumerate() {
        output[index * 4..index * 4 + 4].copy_from_slice(&value.to_be_bytes());
    }
    output
}

pub(super) fn accept_key(key: &str) -> String {
    let mut input = key.as_bytes().to_vec();
    input.extend_from_slice(GUID.as_bytes());
    base64_encode(&sha1(&input))
}

struct HttpHead {
    start: String,
    headers: Vec<(String, String)>,
}

impl HttpHead {
    fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(candidate, _)| candidate == name)
            .map(|(_, value)| value.as_str())
    }
}

fn parse_head(data: &[u8]) -> Result<HttpHead, TransportError> {
    let text = std::str::from_utf8(data)
        .map_err(|_| TransportError::Connect("HTTP header is not UTF-8".to_owned()))?;
    let mut lines = text.split("\r\n");
    let start = lines
        .next()
        .ok_or_else(|| TransportError::Connect("missing HTTP start line".to_owned()))?
        .to_owned();
    let mut headers = Vec::new();
    for line in lines {
        if line.is_empty() {
            break;
        }
        let (name, value) = line
            .split_once(':')
            .ok_or_else(|| TransportError::Connect("invalid HTTP header".to_owned()))?;
        headers.push((name.trim().to_ascii_lowercase(), value.trim().to_owned()));
    }
    Ok(HttpHead { start, headers })
}

async fn read_head(stream: &mut TcpStream) -> Result<HttpHead, TransportError> {
    let mut data = Vec::with_capacity(1024);
    while !data.ends_with(b"\r\n\r\n") {
        if data.len() >= MAX_HEADER_BYTES {
            return Err(TransportError::Connect(
                "HTTP header exceeds the size limit".to_owned(),
            ));
        }
        let mut byte = [0u8; 1];
        let count = stream.read(&mut byte).await?;
        if count == 0 {
            return Err(TransportError::UnexpectedEof);
        }
        data.push(byte[0]);
    }
    parse_head(&data)
}

fn has_token(value: Option<&str>, expected: &str) -> bool {
    value.is_some_and(|value| {
        value
            .split(',')
            .any(|token| token.trim().eq_ignore_ascii_case(expected))
    })
}

fn validate_upgrade(head: &HttpHead) -> Result<(), TransportError> {
    if !head
        .header("upgrade")
        .is_some_and(|value| value.eq_ignore_ascii_case("websocket"))
        || !has_token(head.header("connection"), "upgrade")
    {
        return Err(TransportError::Connect(
            "invalid WebSocket upgrade headers".to_owned(),
        ));
    }
    Ok(())
}

pub(super) async fn client_handshake(
    stream: &mut TcpStream,
    host: &str,
    path: &str,
) -> Result<(), TransportError> {
    let nonce = random_bytes::<16>();
    let key = base64_encode(&nonce);
    let request = format!(
        "GET {path} HTTP/1.1\r\nHost: {host}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: {key}\r\nSec-WebSocket-Version: 13\r\n\r\n"
    );
    stream.write_all(request.as_bytes()).await?;
    stream.flush().await?;
    let response = read_head(stream).await?;
    let mut parts = response.start.split_whitespace();
    if parts.next() != Some("HTTP/1.1") || parts.next() != Some("101") {
        return Err(TransportError::Connect(format!(
            "unexpected WebSocket response: {}",
            response.start
        )));
    }
    validate_upgrade(&response)?;
    let expected = accept_key(&key);
    if response.header("sec-websocket-accept") != Some(expected.as_str()) {
        return Err(TransportError::Connect(
            "invalid Sec-WebSocket-Accept".to_owned(),
        ));
    }
    Ok(())
}

pub(super) async fn server_handshake(stream: &mut TcpStream) -> Result<String, TransportError> {
    let request = read_head(stream).await?;
    let mut parts = request.start.split_whitespace();
    if parts.next() != Some("GET")
        || parts.next().is_none()
        || parts.next() != Some("HTTP/1.1")
        || parts.next().is_some()
    {
        return Err(TransportError::Connect(
            "invalid WebSocket HTTP request".to_owned(),
        ));
    }
    let path = request.start.split_whitespace().nth(1).unwrap().to_owned();
    validate_upgrade(&request)?;
    if request.header("sec-websocket-version") != Some("13") {
        return Err(TransportError::Connect(
            "unsupported WebSocket version".to_owned(),
        ));
    }
    let key = request
        .header("sec-websocket-key")
        .ok_or_else(|| TransportError::Connect("missing Sec-WebSocket-Key".to_owned()))?;
    if base64_decode(key).is_none_or(|decoded| decoded.len() != 16) {
        return Err(TransportError::Connect(
            "invalid Sec-WebSocket-Key".to_owned(),
        ));
    }
    let response = format!(
        "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: {}\r\n\r\n",
        accept_key(key)
    );
    stream.write_all(response.as_bytes()).await?;
    stream.flush().await?;
    Ok(path)
}
