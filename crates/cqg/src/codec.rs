//! Decode one WebAPI envelope and verify proto2 required fields on the wire.

use crate::proto::{
    web_api_2::{ClientMsg, ServerMsg},
    FILE_DESCRIPTOR_SET,
};
use anyhow::{ensure, Context, Result};
use prost::{
    encoding::{decode_key, decode_varint, skip_field, DecodeContext, WireType},
    Message,
};
use prost_types::{
    field_descriptor_proto::{Label, Type},
    DescriptorProto, FileDescriptorSet,
};
use std::{
    collections::{HashMap, HashSet},
    sync::OnceLock,
};

pub fn decode_client(bytes: &[u8]) -> Result<ClientMsg> {
    decode(bytes, ".WebAPI_2.ClientMsg")
}

pub fn decode_server(bytes: &[u8]) -> Result<ServerMsg> {
    decode(bytes, ".WebAPI_2.ServerMsg")
}

fn decode<M: Message + Default>(bytes: &[u8], name: &str) -> Result<M> {
    let message = M::decode(bytes)?;
    // prost projects missing required scalars to their defaults. Verify presence
    // against the official descriptor before exposing a decoded envelope.
    let schema = SCHEMA
        .get_or_init(Schema::load)
        .as_ref()
        .map_err(|err| anyhow::anyhow!("invalid CQG descriptor: {err}"))?;
    schema.validate(name, &[bytes], 0)?;
    Ok(message)
}

static SCHEMA: OnceLock<Result<Schema, prost::DecodeError>> = OnceLock::new();

#[derive(Default)]
struct Schema {
    messages: HashMap<String, MessageRules>,
}

#[derive(Default)]
struct MessageRules {
    required: HashMap<u32, String>,
    children: HashMap<u32, ChildMessage>,
}

struct ChildMessage {
    name: String,
    repeated: bool,
}

impl Schema {
    fn load() -> Result<Self, prost::DecodeError> {
        let mut schema = Self::default();
        for file in FileDescriptorSet::decode(FILE_DESCRIPTOR_SET)?.file {
            let package = format!(".{}", file.package());
            for message in &file.message_type {
                schema.add_message(&package, message);
            }
        }
        Ok(schema)
    }

    fn add_message(&mut self, parent: &str, descriptor: &DescriptorProto) {
        let name = format!("{parent}.{}", descriptor.name());
        for nested in &descriptor.nested_type {
            self.add_message(&name, nested);
        }
        let mut rules = MessageRules::default();
        for field in &descriptor.field {
            let tag = field.number() as u32;
            if field.label() == Label::Required {
                rules.required.insert(tag, field.name().to_owned());
            }
            if field.r#type() == Type::Message {
                rules.children.insert(
                    tag,
                    ChildMessage {
                        name: field.type_name().to_owned(),
                        repeated: field.label() == Label::Repeated,
                    },
                );
            }
        }
        self.messages.insert(name, rules);
    }

    fn validate(&self, name: &str, fragments: &[&[u8]], depth: usize) -> Result<()> {
        ensure!(depth < 100, "CQG message nesting limit exceeded");
        let rules = self
            .messages
            .get(name)
            .context("missing CQG message descriptor")?;
        let mut present = HashSet::new();
        let mut singular_children: HashMap<u32, Vec<&[u8]>> = HashMap::new();
        for mut bytes in fragments.iter().copied() {
            while !bytes.is_empty() {
                let (tag, wire_type) = decode_key(&mut bytes)?;
                if rules.required.contains_key(&tag) {
                    present.insert(tag);
                }

                if let Some(child) = rules.children.get(&tag) {
                    ensure!(
                        wire_type == WireType::LengthDelimited,
                        "invalid CQG message wire type"
                    );
                    let len = usize::try_from(decode_varint(&mut bytes)?)?;
                    let (payload, rest) = bytes
                        .split_at_checked(len)
                        .context("truncated CQG message")?;
                    if child.repeated {
                        self.validate(&child.name, &[payload], depth + 1)?;
                    } else {
                        // Singular messages may occur more than once. Required
                        // fields can be split across their merged occurrences.
                        singular_children.entry(tag).or_default().push(payload);
                    }
                    bytes = rest;
                } else {
                    skip_field(wire_type, tag, &mut bytes, DecodeContext::default())?;
                }
            }
        }
        for (tag, field) in &rules.required {
            ensure!(
                present.contains(tag),
                "missing required CQG field {name}.{field}"
            );
        }
        for (tag, fragments) in singular_children {
            self.validate(&rules.children[&tag].name, &fragments, depth + 1)?;
        }
        Ok(())
    }
}
