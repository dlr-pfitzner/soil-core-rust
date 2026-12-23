use bytes::Bytes;
use soil_core::encoding::{BinaryEncoding, MessageEncoding};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut arguments = std::env::args().skip(1);
    match arguments.next().as_deref() {
        Some("decode") => {
            let input = arguments.next().ok_or("missing hexadecimal input")?;
            let data = hex::decode(input)?;
            let encoding = BinaryEncoding::default();
            let message = encoding.decode(Bytes::from(data))?;
            let encoded = encoding.encode(&message)?;
            println!("{}", hex::encode(encoded));
            Ok(())
        }
        _ => Err("usage: soil-codec decode <hex>".into()),
    }
}
