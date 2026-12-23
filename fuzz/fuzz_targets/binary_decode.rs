#![no_main]

use libfuzzer_sys::fuzz_target;
use soil_core::encoding::{BinaryEncoding, MessageEncoding};

fuzz_target!(|data: &[u8]| {
    let encoding = BinaryEncoding::default();
    let _ = encoding.decode(data.to_vec().into());
    let _ = encoding.decode_value(data.to_vec().into());
});
