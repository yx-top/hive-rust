//! Uncompressed ORC 0.12 stripes for the types missing from orc-rust's writer.
//! Uses standard DIRECT/RLEv1 streams and real nested/decimal ORC schema nodes.
//! Batches are bounded by the enclosing columnar encoder; no file-wide rows or
//! statistics are retained. The independent orc-rust reader validates roundtrips.
use super::*;
use orc_rust::proto;
use prost::Message;
use std::io::Write;

fn schema_node(ty: &DataType, types: &mut Vec<proto::Type>) -> Result<u32> {
    use proto::r#type::Kind as K;
    let index = types.len() as u32;
    types.push(proto::Type::default());
    let mut node = proto::Type::default();
    node.kind = Some(match ty {
        DataType::Null => bail!("VOID cannot be stored as an ORC column type"),
        DataType::Boolean => K::Boolean,
        DataType::TinyInt => K::Byte,
        DataType::SmallInt => K::Short,
        DataType::Int => K::Int,
        DataType::BigInt => K::Long,
        DataType::Float => K::Float,
        DataType::Double => K::Double,
        DataType::String => K::String,
        DataType::Date => K::Date,
        DataType::Timestamp => K::Timestamp,
        DataType::Decimal { precision, scale } => {
            node.precision = Some(u32::from(*precision));
            node.scale = Some(u32::from(*scale));
            K::Decimal
        }
        DataType::Array(element) => {
            node.subtypes.push(schema_node(element, types)?);
            K::List
        }
        DataType::Map(key, value) => {
            node.subtypes.push(schema_node(key, types)?);
            node.subtypes.push(schema_node(value, types)?);
            K::Map
        }
        DataType::Struct(fields) => {
            for (name, ty) in fields {
                node.field_names.push(name.clone());
                node.subtypes.push(schema_node(ty, types)?);
            }
            K::Struct
        }
    } as i32);
    types[index as usize] = node;
    Ok(index)
}

fn varint(mut value: u128, bytes: &mut Vec<u8>) {
    while value >= 128 {
        bytes.push((value as u8 & 127) | 128);
        value >>= 7;
    }
    bytes.push(value as u8);
}
fn byte_rle(values: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    for chunk in values.chunks(128) {
        out.push(0u8.wrapping_sub(chunk.len() as u8));
        out.extend_from_slice(chunk);
    }
    out
}
fn bits(values: impl Iterator<Item = bool>) -> Vec<u8> {
    let values = values.collect::<Vec<_>>();
    let mut packed = vec![0u8; values.len().div_ceil(8)];
    for (i, value) in values.into_iter().enumerate() {
        if value {
            packed[i / 8] |= 1 << (7 - i % 8);
        }
    }
    byte_rle(&packed)
}
fn integers(values: impl Iterator<Item = i64>, signed: bool) -> Vec<u8> {
    let values = values.collect::<Vec<_>>();
    let mut out = Vec::new();
    for chunk in values.chunks(128) {
        out.push(0u8.wrapping_sub(chunk.len() as u8));
        for value in chunk {
            let encoded = if signed {
                ((*value as u64) << 1) ^ ((*value >> 63) as u64)
            } else {
                *value as u64
            };
            varint(u128::from(encoded), &mut out);
        }
    }
    out
}

struct Streams {
    headers: Vec<proto::Stream>,
    bytes: Vec<u8>,
}
impl Streams {
    fn push(&mut self, column: u32, kind: proto::stream::Kind, bytes: Vec<u8>) {
        self.headers.push(proto::Stream {
            kind: Some(kind as i32),
            column: Some(column),
            length: Some(bytes.len() as u64),
        });
        self.bytes.extend(bytes);
    }
}

fn encode(ty: &DataType, values: &[&Value], next: &mut u32, streams: &mut Streams) -> Result<()> {
    use proto::stream::Kind as K;
    crate::control::checkpoint()?;
    let column = *next;
    *next += 1;
    if values.iter().any(|value| matches!(value, Value::Null)) {
        streams.push(
            column,
            K::Present,
            bits(values.iter().map(|value| !matches!(value, Value::Null))),
        );
    }
    let present = values
        .iter()
        .copied()
        .filter(|value| !matches!(value, Value::Null))
        .collect::<Vec<_>>();
    match ty {
        DataType::Null => bail!("VOID cannot be stored as an ORC column type"),
        DataType::Boolean => streams.push(
            column,
            K::Data,
            bits(present.iter().map(|v| {
                let Value::Boolean(v) = v else { unreachable!() };
                *v
            })),
        ),
        DataType::TinyInt => streams.push(
            column,
            K::Data,
            byte_rle(
                &present
                    .iter()
                    .map(|v| {
                        let Value::Integer(v) = v else { unreachable!() };
                        *v as u8
                    })
                    .collect::<Vec<_>>(),
            ),
        ),
        DataType::SmallInt | DataType::Int | DataType::BigInt => streams.push(
            column,
            K::Data,
            integers(
                present.iter().map(|v| {
                    let Value::Integer(v) = v else { unreachable!() };
                    *v
                }),
                true,
            ),
        ),
        DataType::Float | DataType::Double => {
            let mut bytes = Vec::new();
            for v in present {
                let Value::Float(v) = v else { unreachable!() };
                if *ty == DataType::Float {
                    bytes.extend_from_slice(&(*v as f32).to_le_bytes());
                } else {
                    bytes.extend_from_slice(&v.to_le_bytes());
                }
            }
            streams.push(column, K::Data, bytes);
        }
        DataType::String => {
            let mut bytes = Vec::new();
            let mut lengths = Vec::new();
            for v in present {
                let Value::String(v) = v else { unreachable!() };
                lengths.push(v.len() as i64);
                bytes.extend_from_slice(v.as_bytes());
            }
            streams.push(column, K::Data, bytes);
            streams.push(column, K::Length, integers(lengths.into_iter(), false));
        }
        DataType::Decimal { .. } => {
            let mut data = Vec::new();
            let mut scales = Vec::new();
            for v in present {
                let Value::Decimal(v) = v else { unreachable!() };
                varint(
                    ((v.unscaled as u128) << 1) ^ ((v.unscaled >> 127) as u128),
                    &mut data,
                );
                scales.push(i64::from(v.scale));
            }
            streams.push(column, K::Data, data);
            streams.push(column, K::Secondary, integers(scales.into_iter(), true));
        }
        DataType::Date => {
            let epoch = chrono::NaiveDate::from_ymd_opt(1970, 1, 1).unwrap();
            let dates = present
                .iter()
                .map(|v| {
                    let Value::Date(v) = v else { unreachable!() };
                    Ok((chrono::NaiveDate::parse_from_str(v, "%Y-%m-%d")? - epoch).num_days())
                })
                .collect::<Result<Vec<_>>>()?;
            streams.push(column, K::Data, integers(dates.into_iter(), true));
        }
        DataType::Timestamp => {
            let mut seconds = Vec::new();
            let mut fractions = Vec::new();
            for v in present {
                let Value::Timestamp(v) = v else {
                    unreachable!()
                };
                let stamp =
                    chrono::NaiveDateTime::parse_from_str(v, "%Y-%m-%d %H:%M:%S%.f")?.and_utc();
                let mut second = stamp.timestamp();
                let nanos = i64::from(stamp.timestamp_subsec_nanos());
                // ORC-763's pre-epoch representation cannot express this interval.
                ensure!(
                    second != -1 || nanos <= 999_999,
                    "ORC cannot exactly represent this pre-epoch timestamp; use PARQUET/TEXTFILE"
                );
                if second < 0 && nanos > 999_999 {
                    second += 1;
                }
                seconds.push(second - 1_420_070_400);
                let encoded = if nanos == 0 {
                    0
                } else if nanos % 100 != 0 {
                    nanos << 3
                } else {
                    let mut value = nanos / 100;
                    let mut trailing = 1;
                    while value % 10 == 0 && trailing < 7 {
                        value /= 10;
                        trailing += 1;
                    }
                    (value << 3) | trailing
                };
                fractions.push(encoded);
            }
            streams.push(column, K::Data, integers(seconds.into_iter(), true));
            streams.push(column, K::Secondary, integers(fractions.into_iter(), false));
        }
        DataType::Array(element) => {
            let mut flat = Vec::new();
            let mut lengths = Vec::new();
            for v in present {
                let Value::Array(v) = v else { unreachable!() };
                lengths.push(v.len() as i64);
                flat.extend(v.iter());
            }
            streams.push(column, K::Length, integers(lengths.into_iter(), false));
            encode(element, &flat, next, streams)?;
        }
        DataType::Map(key, value) => {
            let mut keys = Vec::new();
            let mut children = Vec::new();
            let mut lengths = Vec::new();
            for v in present {
                let Value::Map(v) = v else { unreachable!() };
                lengths.push(v.len() as i64);
                for (k, v) in v {
                    keys.push(k);
                    children.push(v);
                }
            }
            streams.push(column, K::Length, integers(lengths.into_iter(), false));
            encode(key, &keys, next, streams)?;
            encode(value, &children, next, streams)?;
        }
        DataType::Struct(fields) => {
            for (index, (_, ty)) in fields.iter().enumerate() {
                let children = present
                    .iter()
                    .map(|v| {
                        let Value::Struct(v) = v else { unreachable!() };
                        &v[index].1
                    })
                    .collect::<Vec<_>>();
                encode(ty, &children, next, streams)?;
            }
        }
    }
    Ok(())
}

pub(super) struct Writer<'a> {
    file: &'a mut File,
    types: Vec<proto::Type>,
    stripes: Vec<proto::StripeInformation>,
    rows: u64,
}
impl<'a> Writer<'a> {
    pub fn new(file: &'a mut File, table: &Table) -> Result<Self> {
        let root = DataType::Struct(
            table
                .columns
                .iter()
                .map(|column| (column.name.clone(), column.data_type.clone()))
                .collect(),
        );
        let mut types = Vec::new();
        schema_node(&root, &mut types)?;
        file.write_all(b"ORC")?;
        Ok(Self {
            file,
            types,
            stripes: Vec::new(),
            rows: 0,
        })
    }
    pub fn batch(&mut self, batch: &RecordBatch, table: &Table) -> Result<()> {
        let rows = (0..batch.num_rows())
            .map(|row| {
                batch
                    .columns()
                    .iter()
                    .zip(&table.columns)
                    .map(|(array, column)| super::cell(array.as_ref(), row, &column.data_type))
                    .collect::<Result<Vec<_>>>()
            })
            .collect::<Result<Vec<_>>>()?;
        let mut streams = Streams {
            headers: Vec::new(),
            bytes: Vec::new(),
        };
        let mut next = 1u32;
        for (index, column) in table.columns.iter().enumerate() {
            let values = rows.iter().map(|row| &row[index]).collect::<Vec<_>>();
            encode(&column.data_type, &values, &mut next, &mut streams)?;
        }
        ensure!(
            next as usize == self.types.len(),
            "ORC schema/stream column count mismatch"
        );
        let footer = proto::StripeFooter {
            streams: streams.headers,
            columns: (0..self.types.len())
                .map(|_| proto::ColumnEncoding {
                    kind: Some(proto::column_encoding::Kind::Direct as i32),
                    ..Default::default()
                })
                .collect(),
            writer_timezone: Some("UTC".into()),
            ..Default::default()
        }
        .encode_to_vec();
        let offset = self.file.stream_position()?;
        self.file.write_all(&streams.bytes)?;
        self.file.write_all(&footer)?;
        self.stripes.push(proto::StripeInformation {
            offset: Some(offset),
            index_length: Some(0),
            data_length: Some(streams.bytes.len() as u64),
            footer_length: Some(footer.len() as u64),
            number_of_rows: Some(rows.len() as u64),
            ..Default::default()
        });
        self.rows += rows.len() as u64;
        Ok(())
    }
    pub fn finish(self) -> Result<()> {
        let content = self.file.stream_position()?;
        let footer = proto::Footer {
            header_length: Some(3),
            content_length: Some(content - 3),
            stripes: self.stripes,
            types: self.types,
            number_of_rows: Some(self.rows),
            row_index_stride: Some(0),
            software_version: Some("hive-rust".into()),
            ..Default::default()
        }
        .encode_to_vec();
        self.file.write_all(&footer)?;
        let postscript = proto::PostScript {
            footer_length: Some(footer.len() as u64),
            compression: Some(proto::CompressionKind::None as i32),
            version: vec![0, 12],
            metadata_length: Some(0),
            writer_version: Some(6),
            magic: Some("ORC".into()),
            ..Default::default()
        }
        .encode_to_vec();
        ensure!(
            postscript.len() < 256,
            "ORC postscript exceeds one byte length"
        );
        self.file.write_all(&postscript)?;
        self.file.write_all(&[postscript.len() as u8])?;
        Ok(())
    }
}
