#![no_main]

use libfuzzer_sys::fuzz_target;
use soil_core::framing::SyncByteLengthFraming;

fuzz_target!(|data: &[u8]| {
    let sync_length = data.first().map_or(2, |value| usize::from(value % 4) + 1);
    let maximum = data.get(1).map_or(65_535, |value| usize::from(*value) + 1);
    let mut framing = SyncByteLengthFraming::new(vec![0xaa; sync_length], maximum).unwrap();
    let _ = framing.process_bytes(data.get(2..).unwrap_or_default());
});
