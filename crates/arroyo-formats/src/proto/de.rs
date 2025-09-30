use crate::float_to_json;
use anyhow::anyhow;
use arroyo_rpc::formats::ProtobufFormat;
use arroyo_types::SourceError;
use base64::prelude::BASE64_STANDARD;
use base64::Engine;
use integer_encoding::VarInt;
use prost_reflect::{DescriptorPool,ReflectMessage as _, DynamicMessage, FieldDescriptor, Kind, MapKey, Value};
use serde_json::Value as JsonValue;
use std::collections::HashSet;
use tracing::warn;

/// Visitor struct to prevent infinite recursion when deserializing protobuf messages
#[derive(Debug)]
struct ProtoDeserializationVisitor {
    visited: HashSet<String>,
    depth: usize,
    max_depth: usize,
}

impl ProtoDeserializationVisitor {
    fn new() -> Self {
        Self {
            visited: HashSet::new(),
            depth: 0,
            max_depth: 10, // Conservative default to prevent deep recursion
        }
    }

    fn enter_message(&mut self, message_name: &str) -> bool {
        if self.depth >= self.max_depth || self.visited.contains(message_name) {
            false // Cycle detected or too deep
        } else {
            self.visited.insert(message_name.to_string());
            self.depth += 1;
            true
        }
    }

    fn exit_message(&mut self, message_name: &str) {
        self.visited.remove(message_name);
        self.depth -= 1;
    }
}

pub(crate) fn deserialize_proto(
    pool: &mut DescriptorPool,
    proto: &ProtobufFormat,
    mut msg: &[u8],
) -> Result<serde_json::Value, SourceError> {
    if proto.confluent_schema_registry {
        skip_confluent_header(&mut msg).map_err(|e| {
            SourceError::bad_data(format!("invalid confluent schema header: {e:?}"))
        })?;
    }

    if proto.length_delimited {
        read_varint(&mut msg)
            .map_err(|e| SourceError::bad_data(format!("invalid protobuf varint: {e:?}")))?;
    }

    let message = proto.message_name.as_ref().expect("no message name");
    let descriptor = pool.get_message_by_name(message).expect("no descriptor");

    let msg = DynamicMessage::decode(descriptor, msg)
        .map_err(|e| SourceError::bad_data(format!("failed to deserialize protobuf: {e:?}")))?;

    let mut visitor = ProtoDeserializationVisitor::new();
    Ok(proto_to_json_with_visitor(&msg, &mut visitor))
}

pub(crate) fn proto_to_json(message: &DynamicMessage) -> JsonValue {
    let mut visitor = ProtoDeserializationVisitor::new();
    proto_to_json_with_visitor(message, &mut visitor)
}

pub(crate) fn proto_to_json_with_visitor(
    message: &DynamicMessage,
    visitor: &mut ProtoDeserializationVisitor,
) -> JsonValue {
    let mut obj = serde_json::Map::new();

    for (field, value) in message.fields() {
        obj.insert(
            field.name().to_string(),
            proto_value_to_json_with_visitor(&field, value, visitor),
        );
    }

    JsonValue::Object(obj)
}

fn proto_value_to_json(field: &FieldDescriptor, value: &Value) -> JsonValue {
    let mut visitor = ProtoDeserializationVisitor::new();
    proto_value_to_json_with_visitor(field, value, &mut visitor)
}

fn proto_value_to_json_with_visitor(
    field: &FieldDescriptor,
    value: &Value,
    visitor: &mut ProtoDeserializationVisitor,
) -> JsonValue {
    match value {
        Value::Bool(b) => JsonValue::Bool(*b),
        Value::I32(i) => JsonValue::Number((*i).into()),
        Value::I64(i) => JsonValue::Number((*i).into()),
        Value::U32(u) => JsonValue::Number((*u).into()),
        Value::U64(u) => JsonValue::Number((*u).into()),
        Value::F32(f) => float_to_json(*f as f64),
        Value::F64(f) => float_to_json(*f),
        Value::String(s) => JsonValue::String(s.clone()),
        Value::Bytes(b) => JsonValue::String(BASE64_STANDARD.encode(b)),
        Value::EnumNumber(i) => JsonValue::String(
            (match field.kind() {
                Kind::Enum(desc) => desc.get_value(*i).map(|v| v.name().to_string()),
                _ => None,
            })
            .unwrap_or_default(),
        ),
        Value::Message(m) => {
            let descriptor= m.descriptor();
            let message_name = descriptor.full_name();
            if visitor.enter_message(&message_name) {
                let result = proto_to_json_with_visitor(m, visitor);
                visitor.exit_message(&message_name);
                result
            } else {
                // Cycle detected or too deep - return a placeholder
                warn!(
                    "Protobuf message cycle or excessive depth detected for message '{}', returning null",
                    message_name
                );
                JsonValue::Null
            }
        }
        Value::List(l) => JsonValue::Array(
            l.iter()
                .map(|v| proto_value_to_json_with_visitor(field, v, visitor))
                .collect(),
        ),
        Value::Map(m) => {
            let value_field = match field.kind() {
                Kind::Message(m) => {
                    if m.is_map_entry() {
                        m.map_entry_value_field()
                    } else {
                        return JsonValue::Null;
                    }
                }
                _ => {
                    return JsonValue::Null;
                }
            };
            let mut map = serde_json::Map::new();
            for (k, v) in m {
                let key = match k {
                    MapKey::Bool(b) => b.to_string(),
                    MapKey::I32(i) => i.to_string(),
                    MapKey::I64(i) => i.to_string(),
                    MapKey::U32(u) => u.to_string(),
                    MapKey::U64(u) => u.to_string(),
                    MapKey::String(s) => s.to_string(),
                };
                map.insert(key, proto_value_to_json_with_visitor(&value_field, v, visitor));
            }
            JsonValue::Object(map)
        }
    }
}

// see: https://docs.confluent.io/platform/current/schema-registry/fundamentals/serdes-develop/index.html#wire-format
fn skip_confluent_header(msg: &mut &[u8]) -> anyhow::Result<()> {
    // skip magic byte + schema ID
    *msg = &msg[5..];

    // skip message indexes array
    if msg[0] == 0 {
        *msg = &msg[1..];
    } else {
        let count = read_varint(msg)?;
        for _ in 0..count {
            read_varint(msg)?;
        }
    }
    Ok(())
}

fn read_varint(msg: &mut &[u8]) -> anyhow::Result<i32> {
    let (value, bytes_read) =
        i32::decode_var(msg).ok_or_else(|| anyhow!("could not read varint"))?;
    *msg = &msg[bytes_read..];
    Ok(value)
}
