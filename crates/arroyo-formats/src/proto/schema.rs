use anyhow::{anyhow, bail, Context};
use arrow_schema::{DataType, Field, Schema};
use arroyo_types::ArroyoExtensionType;
use prost_reflect::{Cardinality, DescriptorPool, FieldDescriptor, Kind, MessageDescriptor};
use regex::Regex;
use std::collections::{HashMap, HashSet};
use std::env::temp_dir;
use std::path::Path;
use std::sync::Arc;
use tracing::warn;
use uuid::Uuid;

/// Visitor struct to prevent infinite recursion when processing protobuf schemas
#[derive(Debug)]
struct ProtoSchemaVisitor {
    visited: HashSet<String>,
    depth: usize,
    max_depth: usize,
}

impl ProtoSchemaVisitor {
    fn new() -> Self {
        Self {
            visited: HashSet::new(),
            depth: 0,
            max_depth: 10, // Conservative default to prevent deep recursion
        }
    }

    fn with_max_depth(max_depth: usize) -> Self {
        Self {
            visited: HashSet::new(),
            depth: 0,
            max_depth,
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

fn protobuf_to_arrow_datatype(
    field: &FieldDescriptor,
    in_list: bool,
) -> (DataType, Option<ArroyoExtensionType>) {
    let mut visitor = ProtoSchemaVisitor::new();
    protobuf_to_arrow_datatype_with_visitor(field, &mut visitor, in_list)
}

fn protobuf_to_arrow_datatype_with_visitor(
    field: &FieldDescriptor,
    visitor: &mut ProtoSchemaVisitor,
    in_list: bool,
) -> (DataType, Option<ArroyoExtensionType>) {
    if field.is_list() && !in_list {
        let (dt, ext) = protobuf_to_arrow_datatype_with_visitor(field, visitor, true);
        return (
            DataType::List(Arc::new(ArroyoExtensionType::add_metadata(
                ext,
                Field::new("item", dt, true),
            ))),
            None,
        );
    }
    (
        match field.kind() {
            Kind::Bool => DataType::Boolean,
            Kind::Int32 | Kind::Sint32 | Kind::Sfixed32 => DataType::Int32,
            Kind::Int64 | Kind::Sint64 | Kind::Sfixed64 => DataType::Int64,
            Kind::Uint32 | Kind::Fixed32 => DataType::UInt32,
            Kind::Uint64 | Kind::Fixed64 => DataType::UInt64,
            Kind::Float => DataType::Float32,
            Kind::Double => DataType::Float64,
            Kind::String | Kind::Bytes => DataType::Utf8,
            Kind::Message(message) => {
                if field.is_map() {
                    // we don't currently support maps so treat maps as raw json
                    return (DataType::Utf8, Some(ArroyoExtensionType::JSON));
                } else {
                    let message_name = message.full_name();

                    // Check if this message type references itself recursively
                    if message_has_recursive_reference(&message) {
                        // This message type can potentially cause infinite recursion
                        warn!(
                            "Protobuf message '{}' contains recursive references, converting to JSON to prevent stack overflow",
                            message_name
                        );
                        return (DataType::Utf8, Some(ArroyoExtensionType::JSON));
                    }

                    if visitor.enter_message(&message_name) {
                        let fields = fields_for_message_with_visitor(&message, visitor);
                        visitor.exit_message(&message_name);
                        DataType::Struct(fields.into())
                    } else {
                        // Cycle detected or too deep - fall back to JSON
                        warn!(
                            "Protobuf schema cycle or excessive depth detected for message '{}', falling back to JSON representation",
                            message_name
                        );
                        return (DataType::Utf8, Some(ArroyoExtensionType::JSON));
                    }
                }
            }
            Kind::Enum(_) => DataType::Utf8,
        },
        None,
    )
}

/// Check if a message contains any recursive references that could cause infinite loops
fn message_has_recursive_reference(message: &MessageDescriptor) -> bool {
    let message_name = message.full_name().to_string();
    let mut visited = HashSet::new();
    check_message_references(message, &message_name, &mut visited, 0, 3) // Max depth of 3 for initial scan
}

/// Recursively check if a message references the target message
fn check_message_references(
    message: &MessageDescriptor,
    target_name: &str,
    visited: &mut HashSet<String>,
    depth: usize,
    max_depth: usize,
) -> bool {
    if depth > max_depth {
        return false; // Stop deep scanning to avoid performance issues
    }

    let current_name = message.full_name().to_string();
    if visited.contains(&current_name) {
        return false; // Already processed this message
    }
    visited.insert(current_name.clone());

    for field in message.fields() {
        if let Kind::Message(field_message) = field.kind() {
            if field.is_map() {
                continue; // Maps are handled as JSON anyway
            }

            let field_message_name = field_message.full_name().to_string();

            // Direct reference to target message
            if &field_message_name == target_name {
                return true;
            }

            // Recursive check for indirect references
            if check_message_references(&field_message, target_name, visited, depth + 1, max_depth) {
                return true;
            }
        }
    }

    visited.remove(&current_name); // Allow revisiting in different paths
    false
}

fn fields_for_message(message: &MessageDescriptor) -> Vec<Arc<Field>> {
    let mut visitor = ProtoSchemaVisitor::new();
    fields_for_message_with_visitor(message, &mut visitor)
}

fn fields_for_message_with_visitor(
    message: &MessageDescriptor,
    visitor: &mut ProtoSchemaVisitor,
) -> Vec<Arc<Field>> {
    message
        .fields()
        .map(|f| {
            let (t, ext) = protobuf_to_arrow_datatype_with_visitor(&f, visitor, false);
            Arc::new(ArroyoExtensionType::add_metadata(
                ext,
                Field::new(f.name(), t, is_nullable(&f)),
            ))
        })
        .collect()
}

pub fn get_pool(encoded: &[u8]) -> anyhow::Result<DescriptorPool> {
    let mut pool = DescriptorPool::global();
    pool.decode_file_descriptor_set(encoded)?;
    Ok(pool)
}

/// Computes an Arrow schema from a protobuf schema
pub fn protobuf_to_arrow(proto_schema: &MessageDescriptor) -> anyhow::Result<Schema> {
    let fields = fields_for_message(proto_schema);
    Ok(Schema::new(fields))
}

fn is_nullable(field: &FieldDescriptor) -> bool {
    field.cardinality() == Cardinality::Optional || field.is_list() || field.is_map()
}

fn is_safe_path(base: &Path, path: &Path) -> bool {
    path.is_relative()
        && path
            .components()
            .all(|c| matches!(c, std::path::Component::Normal(_)))
        && base.join(path).starts_with(base)
}

async fn write_files(base_path: &Path, files: &HashMap<String, String>) -> anyhow::Result<()> {
    for (path_str, content) in files {
        let path = Path::new(&path_str);
        if !is_safe_path(base_path, path) {
            bail!("invalid path '{path_str}' for proto file; must be a normal, relative path");
        }

        let full_path = base_path.join(path);

        if let Some(parent) = full_path.parent() {
            tokio::fs::create_dir_all(parent).await?;
        }

        tokio::fs::write(full_path, content).await?;
    }

    Ok(())
}

#[allow(async_fn_in_trait)]
pub trait ProtoSchemaResolver {
    async fn resolve(&self, path: &str) -> anyhow::Result<Option<String>>;
}

pub struct DefaultProtoSchemaResolver {}

impl ProtoSchemaResolver for DefaultProtoSchemaResolver {
    async fn resolve(&self, _path: &str) -> anyhow::Result<Option<String>> {
        Ok(None)
    }
}

pub async fn schema_file_to_descriptor(
    schema: &str,
    dependencies: &HashMap<String, String>,
) -> anyhow::Result<Vec<u8>> {
    schema_file_to_descriptor_with_resolver(schema, dependencies, DefaultProtoSchemaResolver {})
        .await
}

pub async fn schema_file_to_descriptor_with_resolver<R: ProtoSchemaResolver>(
    schema: &str,
    dependencies: &HashMap<String, String>,
    schema_resolver: R,
) -> anyhow::Result<Vec<u8>> {
    let protoc = prost_build::protoc_from_env();
    let uuid = Uuid::new_v4().to_string();
    let dir = temp_dir().join(uuid);

    tokio::fs::create_dir_all(&dir).await?;

    write_files(&dir, dependencies).await?;
    let input = dir.join("schema.proto");
    tokio::fs::write(&input, schema).await?;

    let output_file = dir.join("schema.bin");

    let import_regex = Regex::new(r"([\w\-_.]+\.proto+): File not found.").unwrap();

    for _ in 0..10 {
        let output = tokio::process::Command::new(&protoc)
            .current_dir(&dir)
            .arg("--descriptor_set_out=schema.bin")
            .arg("--include_imports")
            .arg("-I")
            .arg(".")
            .arg("schema.proto")
            .output()
            .await
            .map_err(|e| anyhow!("unable to compile protobuf; is protoc installed? {e}"))?;

        if !output.status.success() {
            let output = String::from_utf8_lossy(&output.stderr);
            let imports: Vec<_> = output
                .lines()
                .filter_map(|l| {
                    import_regex
                        .captures(l)
                        .map(|c| c.get(1).unwrap().as_str().to_string())
                })
                .collect();

            if imports.is_empty() {
                bail!("failed to compile proto: {}", output);
            }

            let mut extra_deps = HashMap::new();
            for import in imports {
                let schema = schema_resolver
                    .resolve(&import)
                    .await
                    .map_err(|e| anyhow!("Could not resolve protobuf import {import}: {e}"))?
                    .ok_or_else(|| anyhow!("Protobuf import {import} not found"))?;
                extra_deps.insert(import, schema);
            }

            write_files(&dir, &extra_deps).await?;
            continue;
        }

        let bin = tokio::fs::read(&output_file)
            .await
            .context("failed to read protoc output");

        if let Err(e) = tokio::fs::remove_dir_all(&dir).await {
            warn!(
                "Could not clean up temp directory '{:?}' from protobuf compilation: {}",
                dir, e
            );
        }

        return bin;
    }

    bail!("Protobuf imports nested more than 10 layers deep, which is not supported");
}
