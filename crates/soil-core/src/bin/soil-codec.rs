use bytes::Bytes;
use soil_core::encoding::{
    BinaryEncoding, CompactJsonEncoding, JsonEncoding, MessageEncoding, ProtobufEncoding,
};

const USAGE: &str = "usage: soil-codec decode <hex> [binary|json|compact-json|protobuf]";

fn roundtrip(
    encoding: &dyn MessageEncoding,
    data: Bytes,
) -> Result<Bytes, Box<dyn std::error::Error>> {
    let message = encoding.decode(data)?;
    Ok(encoding.encode(&message)?)
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut arguments = std::env::args().skip(1);
    match arguments.next().as_deref() {
        Some("decode") => {
            let input = arguments.next().ok_or("missing hexadecimal input")?;
            let format = arguments.next().unwrap_or_else(|| "binary".to_owned());
            if arguments.next().is_some() {
                return Err(USAGE.into());
            }
            let data = Bytes::from(hex::decode(input)?);
            let encoded = match format.as_str() {
                "binary" => roundtrip(&BinaryEncoding::default(), data)?,
                "json" => roundtrip(&JsonEncoding::new(), data)?,
                "compact-json" => roundtrip(&CompactJsonEncoding::new(), data)?,
                "protobuf" => roundtrip(&ProtobufEncoding::default(), data)?,
                _ => return Err(USAGE.into()),
            };
            println!("{}", hex::encode(encoded));
            Ok(())
        }
        _ => Err(USAGE.into()),
    }
}
