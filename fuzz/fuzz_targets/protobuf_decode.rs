#![no_main]

use libfuzzer_sys::fuzz_target;
use soil_core::ValueType;
use soil_core::encoding::{MessageEncoding, ProtobufEncoding};

fuzz_target!(|data: &[u8]| {
    let encoding = ProtobufEncoding::default();
    let _ = encoding.decode(data.to_vec().into());
    let _ = encoding.decode_value(data.to_vec().into());
    for value_type in [
        ValueType::Null,
        ValueType::Integer,
        ValueType::Double,
        ValueType::String,
        ValueType::Data,
        ValueType::Path,
        ValueType::List,
        ValueType::Map,
    ] {
        let _ = encoding.decode_value_content(data.to_vec().into(), value_type);
    }
});
