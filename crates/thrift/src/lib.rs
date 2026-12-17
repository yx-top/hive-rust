//! Bounded native Thrift Binary Protocol transport shared by Hive services.
use anyhow::{Context, Result, bail, ensure};
use std::{
    collections::BTreeMap,
    io::{self, BufReader, Read, Write},
    net::TcpStream,
    time::Duration,
};

pub const MAX_MESSAGE_BYTES: usize = 8 * 1024 * 1024;
pub const MAX_CONTAINER_ELEMENTS: usize = 100_000;
pub const MAX_TOTAL_ELEMENTS: usize = 200_000;
pub const MAX_DEPTH: usize = 32;
const MAX_METHOD_BYTES: usize = 1024;
const VERSION: u32 = 0x8001_0000;
pub const CALL: i8 = 1;
pub const REPLY: i8 = 2;
pub const EXCEPTION: i8 = 3;
pub const ONEWAY: i8 = 4;

pub type Fields = BTreeMap<i16, Value>;

#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    Bool(bool),
    Byte(i8),
    I16(i16),
    I32(i32),
    I64(i64),
    Double(f64),
    Binary(Vec<u8>),
    Struct(Fields),
    List(i8, Vec<Value>),
    Set(i8, Vec<Value>),
    Map(i8, i8, Vec<(Value, Value)>),
}

impl Value {
    pub fn string(value: impl AsRef<str>) -> Self {
        Self::Binary(value.as_ref().as_bytes().to_vec())
    }
    pub fn as_str(&self) -> Result<&str> {
        Ok(std::str::from_utf8(self.as_binary()?)?)
    }
    pub fn fields(&self) -> Result<&Fields> {
        match self {
            Self::Struct(value) => Ok(value),
            _ => bail!("expected Thrift struct"),
        }
    }
    pub fn as_i32(&self) -> Result<i32> {
        match self {
            Self::I32(value) => Ok(*value),
            _ => bail!("expected Thrift i32"),
        }
    }
    pub fn as_i64(&self) -> Result<i64> {
        match self {
            Self::I64(value) => Ok(*value),
            _ => bail!("expected Thrift i64"),
        }
    }
    pub fn as_bool(&self) -> Result<bool> {
        match self {
            Self::Bool(value) => Ok(*value),
            _ => bail!("expected Thrift bool"),
        }
    }
    pub fn as_binary(&self) -> Result<&[u8]> {
        match self {
            Self::Binary(value) => Ok(value),
            _ => bail!("expected Thrift binary"),
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct Message {
    pub name: String,
    pub message_type: i8,
    pub sequence_id: i32,
    pub fields: Fields,
}

impl Value {
    fn kind(&self) -> i8 {
        match self {
            Self::Bool(_) => 2,
            Self::Byte(_) => 3,
            Self::Double(_) => 4,
            Self::I16(_) => 6,
            Self::I32(_) => 8,
            Self::I64(_) => 10,
            Self::Binary(_) => 11,
            Self::Struct(_) => 12,
            Self::Map(..) => 13,
            Self::Set(..) => 14,
            Self::List(..) => 15,
        }
    }
}

fn valid_kind(kind: i8) -> Result<()> {
    ensure!(
        matches!(kind, 2 | 3 | 4 | 6 | 8 | 10 | 11 | 12 | 13 | 14 | 15),
        "invalid Thrift value type {kind}"
    );
    Ok(())
}

struct Decoder<'a, R> {
    reader: &'a mut R,
    bytes: usize,
    elements: usize,
}

impl<R: Read> Decoder<'_, R> {
    fn read(&mut self, out: &mut [u8]) -> Result<()> {
        ensure!(
            out.len() <= MAX_MESSAGE_BYTES - self.bytes,
            "Thrift message exceeds byte limit"
        );
        self.reader
            .read_exact(out)
            .context("truncated Thrift message")?;
        self.bytes += out.len();
        Ok(())
    }

    fn array<const N: usize>(&mut self) -> Result<[u8; N]> {
        let mut bytes = [0; N];
        self.read(&mut bytes)?;
        Ok(bytes)
    }

    fn byte(&mut self) -> Result<i8> {
        Ok(self.array::<1>()?[0] as i8)
    }

    fn i32(&mut self) -> Result<i32> {
        Ok(i32::from_be_bytes(self.array()?))
    }

    fn length(&mut self, limit: usize) -> Result<usize> {
        let length = usize::try_from(self.i32()?).context("negative Thrift length")?;
        ensure!(length <= limit, "Thrift length exceeds limit {limit}");
        Ok(length)
    }

    fn binary(&mut self, length: usize) -> Result<Vec<u8>> {
        ensure!(
            length <= MAX_MESSAGE_BYTES - self.bytes,
            "Thrift binary exceeds remaining message limit"
        );
        let mut bytes = vec![0; length];
        self.read(&mut bytes)?;
        Ok(bytes)
    }

    fn fields(&mut self, depth: usize) -> Result<Fields> {
        let mut fields = Fields::new();
        loop {
            let kind = self.byte()?;
            if kind == 0 {
                return Ok(fields);
            }
            valid_kind(kind)?;
            let id = i16::from_be_bytes(self.array()?);
            ensure!(!fields.contains_key(&id), "duplicate Thrift field {id}");
            fields.insert(id, self.value(kind, depth + 1)?);
        }
    }

    fn value(&mut self, kind: i8, depth: usize) -> Result<Value> {
        ensure!(depth <= MAX_DEPTH, "Thrift nesting exceeds depth limit");
        ensure!(
            self.elements < MAX_TOTAL_ELEMENTS,
            "Thrift value count exceeds limit"
        );
        self.elements += 1;
        Ok(match kind {
            2 => {
                let value = self.byte()?;
                ensure!(matches!(value, 0 | 1), "invalid Thrift boolean");
                Value::Bool(value == 1)
            }
            3 => Value::Byte(self.byte()?),
            4 => Value::Double(f64::from_be_bytes(self.array()?)),
            6 => Value::I16(i16::from_be_bytes(self.array()?)),
            8 => Value::I32(self.i32()?),
            10 => Value::I64(i64::from_be_bytes(self.array()?)),
            11 => {
                let length = self.length(MAX_MESSAGE_BYTES)?;
                Value::Binary(self.binary(length)?)
            }
            12 => Value::Struct(self.fields(depth)?),
            13 => {
                let key_kind = self.byte()?;
                let value_kind = self.byte()?;
                valid_kind(key_kind)?;
                valid_kind(value_kind)?;
                let length = self.length(MAX_CONTAINER_ELEMENTS)?;
                ensure!(
                    length * 2 <= MAX_TOTAL_ELEMENTS - self.elements,
                    "Thrift map exceeds remaining value limit"
                );
                let mut entries = Vec::with_capacity(length);
                for _ in 0..length {
                    entries.push((
                        self.value(key_kind, depth + 1)?,
                        self.value(value_kind, depth + 1)?,
                    ));
                }
                Value::Map(key_kind, value_kind, entries)
            }
            14 | 15 => {
                let element_kind = self.byte()?;
                valid_kind(element_kind)?;
                let length = self.length(MAX_CONTAINER_ELEMENTS)?;
                ensure!(
                    length <= MAX_TOTAL_ELEMENTS - self.elements,
                    "Thrift collection exceeds remaining value limit"
                );
                let mut values = Vec::with_capacity(length);
                for _ in 0..length {
                    values.push(self.value(element_kind, depth + 1)?);
                }
                if kind == 14 {
                    Value::Set(element_kind, values)
                } else {
                    Value::List(element_kind, values)
                }
            }
            _ => bail!("invalid Thrift value type {kind}"),
        })
    }
}

/// Read one unframed Binary Protocol message. A clean EOF between messages is None.
/// Both standard versioned headers and the legacy unversioned header are accepted.
pub fn read_message(reader: &mut impl Read) -> Result<Option<Message>> {
    let mut first = [0u8];
    loop {
        match reader.read(&mut first) {
            Ok(0) => return Ok(None),
            Ok(_) => break,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(error.into()),
        }
    }
    let mut decoder = Decoder {
        reader,
        bytes: 1,
        elements: 0,
    };
    let mut word = [first[0], 0, 0, 0];
    decoder.read(&mut word[1..])?;
    let header = u32::from_be_bytes(word);
    let (message_type, name_bytes) = if header & 0x8000_0000 != 0 {
        ensure!(
            header & 0xffff_ff00 == VERSION,
            "unsupported Thrift Binary Protocol version"
        );
        let message_type = header as i8;
        let length = decoder.length(MAX_METHOD_BYTES)?;
        (message_type, decoder.binary(length)?)
    } else {
        let length = header as usize;
        ensure!(
            length <= MAX_METHOD_BYTES,
            "Thrift method name exceeds limit"
        );
        let name = decoder.binary(length)?;
        (decoder.byte()?, name)
    };
    ensure!(
        matches!(message_type, CALL | REPLY | EXCEPTION | ONEWAY),
        "invalid Thrift message type"
    );
    let name = String::from_utf8(name_bytes).context("Thrift method name is not UTF-8")?;
    ensure!(!name.is_empty(), "Thrift method name is empty");
    let sequence_id = decoder.i32()?;
    let fields = decoder.fields(0)?;
    Ok(Some(Message {
        name,
        message_type,
        sequence_id,
        fields,
    }))
}

struct Encoder {
    bytes: Vec<u8>,
    elements: usize,
}

impl Encoder {
    fn write(&mut self, bytes: &[u8]) -> Result<()> {
        ensure!(
            bytes.len() <= MAX_MESSAGE_BYTES - self.bytes.len(),
            "Thrift response exceeds byte limit"
        );
        self.bytes.extend_from_slice(bytes);
        Ok(())
    }

    fn byte(&mut self, value: i8) -> Result<()> {
        self.write(&value.to_be_bytes())
    }

    fn length(&mut self, length: usize, limit: usize) -> Result<()> {
        ensure!(length <= limit, "Thrift length exceeds limit {limit}");
        self.write(&i32::try_from(length)?.to_be_bytes())
    }

    fn binary(&mut self, bytes: &[u8]) -> Result<()> {
        self.length(bytes.len(), MAX_MESSAGE_BYTES)?;
        self.write(bytes)
    }

    fn fields(&mut self, fields: &Fields, depth: usize) -> Result<()> {
        for (id, value) in fields {
            self.byte(value.kind())?;
            self.write(&id.to_be_bytes())?;
            self.value(value, depth + 1)?;
        }
        self.byte(0)
    }

    fn value(&mut self, value: &Value, depth: usize) -> Result<()> {
        ensure!(
            depth <= MAX_DEPTH,
            "Thrift response nesting exceeds depth limit"
        );
        ensure!(
            self.elements < MAX_TOTAL_ELEMENTS,
            "Thrift response value count exceeds limit"
        );
        self.elements += 1;
        match value {
            Value::Bool(value) => self.byte(i8::from(*value)),
            Value::Byte(value) => self.byte(*value),
            Value::I16(value) => self.write(&value.to_be_bytes()),
            Value::I32(value) => self.write(&value.to_be_bytes()),
            Value::I64(value) => self.write(&value.to_be_bytes()),
            Value::Double(value) => self.write(&value.to_be_bytes()),
            Value::Binary(value) => self.binary(value),
            Value::Struct(fields) => self.fields(fields, depth),
            Value::List(kind, values) | Value::Set(kind, values) => {
                valid_kind(*kind)?;
                self.byte(*kind)?;
                self.length(values.len(), MAX_CONTAINER_ELEMENTS)?;
                ensure!(
                    values.len() <= MAX_TOTAL_ELEMENTS - self.elements,
                    "Thrift collection exceeds remaining value limit"
                );
                for value in values {
                    ensure!(
                        value.kind() == *kind,
                        "Thrift collection element type mismatch"
                    );
                    self.value(value, depth + 1)?;
                }
                Ok(())
            }
            Value::Map(key_kind, value_kind, entries) => {
                valid_kind(*key_kind)?;
                valid_kind(*value_kind)?;
                self.byte(*key_kind)?;
                self.byte(*value_kind)?;
                self.length(entries.len(), MAX_CONTAINER_ELEMENTS)?;
                ensure!(
                    entries.len() * 2 <= MAX_TOTAL_ELEMENTS - self.elements,
                    "Thrift map exceeds remaining value limit"
                );
                for (key, value) in entries {
                    ensure!(
                        key.kind() == *key_kind && value.kind() == *value_kind,
                        "Thrift map entry type mismatch"
                    );
                    self.value(key, depth + 1)?;
                    self.value(value, depth + 1)?;
                }
                Ok(())
            }
        }
    }
}

fn encode_message(message: &Message) -> Result<Vec<u8>> {
    ensure!(
        matches!(message.message_type, CALL | REPLY | EXCEPTION | ONEWAY),
        "invalid Thrift message type"
    );
    ensure!(
        !message.name.is_empty() && message.name.len() <= MAX_METHOD_BYTES,
        "invalid Thrift method name length"
    );
    let mut encoder = Encoder {
        bytes: Vec::new(),
        elements: 0,
    };
    encoder.write(&(VERSION | u32::from(message.message_type as u8)).to_be_bytes())?;
    encoder.binary(message.name.as_bytes())?;
    encoder.write(&message.sequence_id.to_be_bytes())?;
    encoder.fields(&message.fields, 0)?;
    Ok(encoder.bytes)
}

/// Validate and bound the complete response before writing any bytes to the stream.
pub fn write_message(writer: &mut impl Write, message: &Message) -> Result<()> {
    writer.write_all(&encode_message(message)?)?;
    writer.flush()?;
    Ok(())
}

fn application_exception(name: String, sequence_id: i32, kind: i32, message: String) -> Message {
    Message {
        name,
        message_type: EXCEPTION,
        sequence_id,
        fields: Fields::from([(1, Value::string(message)), (2, Value::I32(kind))]),
    }
}

/// Serve repeated unframed Binary Protocol calls over a blocking TCP connection.
/// Dispatch returns the raw result struct, including success field 0 when applicable.
pub fn serve_connection(
    stream: TcpStream,
    dispatch: impl FnMut(&str, &Fields) -> Result<Fields>,
) -> Result<()> {
    stream.set_read_timeout(Some(Duration::from_secs(30)))?;
    stream.set_write_timeout(Some(Duration::from_secs(30)))?;
    stream.set_nodelay(true)?;
    serve_transport(stream, dispatch)
}

/// Keep one duplex transport so encrypted and plaintext connections use
/// identical protocol framing, limits and persistent-connection semantics.
pub fn serve_transport(
    stream: impl Read + Write,
    dispatch: impl FnMut(&str, &Fields) -> Result<Fields>,
) -> Result<()> {
    serve_with_deadlines(stream, || {}, dispatch)
}

/// Start a separate I/O budget for each request and response. SQL execution
/// time is charged by the service, never against the socket write deadline.
pub fn serve_with_deadlines(
    stream: impl Read + Write,
    mut begin_io: impl FnMut(),
    mut dispatch: impl FnMut(&str, &Fields) -> Result<Fields>,
) -> Result<()> {
    let mut reader = BufReader::new(stream);
    loop {
        begin_io();
        let Some(request) = read_message(&mut reader)? else {
            break;
        };
        if !matches!(request.message_type, CALL | ONEWAY) {
            begin_io();
            write_message(
                reader.get_mut(),
                &application_exception(
                    request.name,
                    request.sequence_id,
                    2,
                    "expected Thrift CALL or ONEWAY".into(),
                ),
            )?;
            continue;
        }
        let result = dispatch(&request.name, &request.fields);
        if request.message_type == ONEWAY {
            continue;
        }
        let response = match result {
            Ok(fields) => Message {
                name: request.name,
                message_type: REPLY,
                sequence_id: request.sequence_id,
                fields,
            },
            Err(error) => {
                application_exception(request.name, request.sequence_id, 6, format!("{error:#}"))
            }
        };
        let encoded = encode_message(&response).or_else(|error| {
            encode_message(&application_exception(
                response.name,
                response.sequence_id,
                6,
                format!("cannot encode Thrift response: {error}"),
            ))
        })?;
        begin_io();
        reader.get_mut().write_all(&encoded)?;
        reader.get_mut().flush()?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::TcpListener;

    fn hex_bytes(text: &str) -> Vec<u8> {
        text.split_whitespace()
            .map(|byte| u8::from_str_radix(byte, 16).unwrap())
            .collect()
    }

    fn independent_fixture() -> Vec<u8> {
        // Binary Protocol v1 CALL, method "ping", sequence id 7. Each field
        // below is specified as literal network bytes independently of Encoder.
        hex_bytes(
            "80 01 00 01 00 00 00 04 70 69 6e 67 00 00 00 07
             02 00 01 01
             03 00 02 fe
             06 00 03 fe d4
             08 00 04 00 01 e2 40
             0a 00 05 ff ff ff ff ff ff ff f7
             04 00 06 3f f8 00 00 00 00 00 00
             0b 00 07 00 00 00 03 61 62 63
             0c 00 08 0b 00 01 00 00 00 01 7a 00
             0f 00 09 08 00 00 00 02 00 00 00 07 00 00 00 08
             0e 00 0a 0b 00 00 00 01 00 00 00 01 78
             0d 00 0b 0b 0a 00 00 00 01 00 00 00 01 6b 00 00 00 00 00 00 00 0b
             00",
        )
    }

    #[test]
    fn reads_and_writes_independent_binary_fixture() -> Result<()> {
        let bytes = independent_fixture();
        let message = read_message(&mut bytes.as_slice())?.unwrap();
        assert_eq!(message.name, "ping");
        assert_eq!(message.message_type, CALL);
        assert_eq!(message.sequence_id, 7);
        assert_eq!(
            message.fields,
            Fields::from([
                (1, Value::Bool(true)),
                (2, Value::Byte(-2)),
                (3, Value::I16(-300)),
                (4, Value::I32(123456)),
                (5, Value::I64(-9)),
                (6, Value::Double(1.5)),
                (7, Value::string("abc")),
                (8, Value::Struct(Fields::from([(1, Value::string("z"))]))),
                (9, Value::List(8, vec![Value::I32(7), Value::I32(8)])),
                (10, Value::Set(11, vec![Value::string("x")])),
                (
                    11,
                    Value::Map(11, 10, vec![(Value::string("k"), Value::I64(11))])
                ),
            ])
        );
        let mut encoded = Vec::new();
        write_message(&mut encoded, &message)?;
        assert_eq!(encoded, bytes);
        Ok(())
    }

    #[test]
    fn reads_legacy_header_and_distinguishes_clean_eof() -> Result<()> {
        let bytes = hex_bytes("00 00 00 04 70 69 6e 67 01 ff ff ff ff 00");
        let message = read_message(&mut bytes.as_slice())?.unwrap();
        assert_eq!(message.sequence_id, -1);
        assert_eq!(message.fields, Fields::new());
        assert!(read_message(&mut &[][..])?.is_none());
        assert!(read_message(&mut &[0x80][..]).is_err());
        for length in 1..independent_fixture().len() {
            assert!(read_message(&mut &independent_fixture()[..length]).is_err());
        }
        Ok(())
    }

    fn with_fields(fields: &[u8]) -> Vec<u8> {
        let mut bytes = hex_bytes("80 01 00 01 00 00 00 01 6d 00 00 00 01");
        bytes.extend_from_slice(fields);
        bytes
    }

    #[test]
    fn rejects_invalid_types_lengths_duplicates_and_collection_limits() {
        for fields in [
            hex_bytes("0b 00 01 ff ff ff ff 00"),
            hex_bytes("0b 00 01 00 80 00 00 00"),
            hex_bytes("01 00 01 00"),
            hex_bytes("02 00 01 02 00"),
            hex_bytes("08 00 01 00 00 00 01 08 00 01 00 00 00 02 00"),
            hex_bytes("0f 00 01 08 00 01 86 a1 00"),
            hex_bytes("0d 00 01 00 08 00 00 00 00 00"),
        ] {
            assert!(read_message(&mut with_fields(&fields).as_slice()).is_err());
        }
        assert!(read_message(&mut hex_bytes("80 02 00 01").as_slice()).is_err());
    }

    #[test]
    fn rejects_excessive_nesting_and_total_elements() {
        let mut nested = Vec::new();
        for _ in 0..=MAX_DEPTH {
            nested.extend_from_slice(&[12, 0, 1]);
        }
        nested.resize(nested.len() + MAX_DEPTH + 2, 0);
        assert!(read_message(&mut with_fields(&nested).as_slice()).is_err());

        let mut fields = Vec::new();
        for id in [1i16, 2] {
            fields.push(15);
            fields.extend_from_slice(&id.to_be_bytes());
            fields.push(2);
            fields.extend_from_slice(&(MAX_CONTAINER_ELEMENTS as i32).to_be_bytes());
            fields.resize(fields.len() + MAX_CONTAINER_ELEMENTS, 0);
        }
        fields.push(0);
        assert!(read_message(&mut with_fields(&fields).as_slice()).is_err());
    }

    #[test]
    fn invalid_or_oversized_responses_write_no_partial_message() {
        let mut message = Message {
            name: "m".into(),
            message_type: REPLY,
            sequence_id: 9,
            fields: Fields::from([(0, Value::List(8, vec![Value::string("wrong")]))]),
        };
        let mut output = Vec::new();
        assert!(write_message(&mut output, &message).is_err());
        assert!(output.is_empty());
        message.fields = Fields::from([(0, Value::Binary(vec![0; MAX_MESSAGE_BYTES]))]);
        assert!(write_message(&mut output, &message).is_err());
        assert!(output.is_empty());
    }

    #[test]
    fn tcp_connection_preserves_sequences_and_recovers_after_dispatch_error() -> Result<()> {
        let listener = TcpListener::bind("127.0.0.1:0")?;
        let address = listener.local_addr()?;
        let worker = std::thread::spawn(move || {
            let (stream, _) = listener.accept().unwrap();
            serve_connection(stream, |name, fields| {
                if name == "bad" {
                    bail!("unknown method");
                }
                ensure!(name == "ping", "unexpected test method");
                assert!(fields.is_empty());
                Ok(Fields::from([(0, Value::I32(42))]))
            })
            .unwrap();
        });
        let mut stream = TcpStream::connect(address)?;
        stream.set_read_timeout(Some(Duration::from_secs(5)))?;
        stream.set_write_timeout(Some(Duration::from_secs(5)))?;
        for (name, sequence) in [("ping", 7i32), ("bad", 8), ("ping", -9)] {
            // Construct each request and expected response from literal wire bytes.
            let mut request = hex_bytes("80 01 00 01");
            request.extend_from_slice(&(name.len() as i32).to_be_bytes());
            request.extend_from_slice(name.as_bytes());
            request.extend_from_slice(&sequence.to_be_bytes());
            request.push(0);
            stream.write_all(&request)?;
            let response = read_message(&mut stream)?.unwrap();
            assert_eq!(response.name, name);
            assert_eq!(response.sequence_id, sequence);
            if name == "bad" {
                assert_eq!(response.message_type, EXCEPTION);
                assert_eq!(response.fields[&2].as_i32()?, 6);
                assert!(response.fields[&1].as_str()?.contains("unknown method"));
            } else {
                let mut expected = hex_bytes("80 01 00 02 00 00 00 04 70 69 6e 67");
                expected.extend_from_slice(&sequence.to_be_bytes());
                expected.extend_from_slice(&hex_bytes("08 00 00 00 00 00 2a 00"));
                assert_eq!(response.message_type, REPLY);
                assert_eq!(encode_message(&response)?, expected);
            }
        }
        drop(stream);
        worker.join().unwrap();
        Ok(())
    }
}
