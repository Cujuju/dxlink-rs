use std::fmt;
use std::sync::Arc;

use prost_reflect::prost_types::{DescriptorProto, FileDescriptorProto};
use prost_reflect::{
    DescriptorError, DescriptorPool, DeserializeOptions, DynamicMessage, MessageDescriptor,
    ReflectMessage, SerializeOptions,
};
use serde_json::Value;

use super::ProtobufError;

#[derive(Debug)]
struct CodecError(String);

impl fmt::Display for CodecError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for CodecError {}

/// Merged descriptor pool for decoding responses.
pub(super) struct ResponsePool(DescriptorPool);

impl ResponsePool {
    pub(super) fn new(
        base: &DescriptorPool,
        registry: &[DescriptorPool],
    ) -> Result<Self, DescriptorError> {
        let mut merged = base.clone();
        for extra in registry {
            // Files whose name is already in the pool are skipped, so a second copy of a
            // well-known type is fine.
            merged.add_file_descriptor_protos(extra.file_descriptor_protos().cloned())?;
        }
        Ok(Self(merged))
    }

    /// Returns the pool to decode `value` with. With `keep_unresolved_any`, it holds an empty
    /// placeholder message for each `Any` type in `value` that is otherwise unknown. The
    /// placeholders last as long as the response, so new type names cannot pile up.
    fn pool_for(&self, value: &Value, keep_unresolved_any: bool) -> DescriptorPool {
        let mut pool = self.0.clone();
        if keep_unresolved_any {
            let mut missing = Vec::new();
            collect_missing_any_types(value, &self.0, &mut missing);
            for name in &missing {
                // A name that clashes with a package cannot be added; decoding then reports it.
                if pool.get_message_by_name(name).is_none() {
                    let _ = pool.add_file_descriptor_proto(synthetic_file_descriptor(name));
                }
            }
        }
        pool
    }
}

pub(super) struct ResponseDecoder<T> {
    pub(super) pool: Arc<ResponsePool>,
    pub(super) message_name: String,
    pub(super) service_name: String,
    pub(super) method_name: String,
    pub(super) ignore_unknown_fields: bool,
    pub(super) keep_unresolved_any: bool,
    pub(super) convert: fn(DynamicMessage) -> Result<T, prost::DecodeError>,
}

impl<T> ResponseDecoder<T> {
    pub(super) fn decode(&self, value: Value) -> Result<T, ProtobufError> {
        let pool = self.pool.pool_for(&value, self.keep_unresolved_any);
        let desc = pool
            .get_message_by_name(&self.message_name)
            .ok_or_else(|| {
                self.decode_err(CodecError(format!(
                    "message '{}' not found in descriptor pool",
                    self.message_name
                )))
            })?;
        let opts = DeserializeOptions::new().deny_unknown_fields(!self.ignore_unknown_fields);
        let dynamic = DynamicMessage::deserialize_with_options(desc, value, &opts)
            .map_err(|err| self.decode_err(err))?;
        (self.convert)(dynamic).map_err(|err| self.decode_err(err))
    }

    fn decode_err(&self, source: impl std::error::Error + Send + Sync + 'static) -> ProtobufError {
        ProtobufError::Decode {
            message: self.message_name.clone(),
            service: self.service_name.clone(),
            method: self.method_name.clone(),
            source: Box::new(source),
        }
    }
}

fn encode_err(
    message: String,
    service: &str,
    method: &str,
    source: impl std::error::Error + Send + Sync + 'static,
) -> ProtobufError {
    ProtobufError::Encode {
        message,
        service: service.to_owned(),
        method: method.to_owned(),
        source: Box::new(source),
    }
}

pub(super) fn encode_dynamic(
    request: &DynamicMessage,
    expected_input: &MessageDescriptor,
    options: &SerializeOptions,
    service: &str,
    method: &str,
) -> Result<Value, ProtobufError> {
    let expected = expected_input.full_name();
    let req_desc = request.descriptor();
    let actual = req_desc.full_name();
    if actual != expected {
        let err = CodecError(format!("expected message type {expected}, got {actual}"));
        return Err(encode_err(expected.to_owned(), service, method, err));
    }
    request
        .serialize_with_options(serde_json::value::Serializer, options)
        .map_err(|err| encode_err(expected.to_owned(), service, method, err))
}

pub(super) fn encode_typed<Req: prost::Message + ReflectMessage>(
    request: &Req,
    options: &SerializeOptions,
    service: &str,
    method: &str,
) -> Result<Value, ProtobufError> {
    let desc = request.descriptor();
    let mut dynamic = DynamicMessage::new(desc.clone());
    dynamic
        .transcode_from(request)
        .map_err(|err| encode_err(desc.full_name().to_owned(), service, method, err))?;
    dynamic
        .serialize_with_options(serde_json::value::Serializer, options)
        .map_err(|err| encode_err(desc.full_name().to_owned(), service, method, err))
}

fn extract_type_url_name(type_url: &str) -> Option<&str> {
    type_url.rsplit_once('/').map(|(_, name)| name)
}

fn is_valid_message_name(name: &str) -> bool {
    !name.is_empty()
        && name.split('.').all(|seg| {
            let mut chars = seg.chars();
            match chars.next() {
                Some(c) if c.is_ascii_alphabetic() || c == '_' => {
                    chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
                }
                _ => false,
            }
        })
}

fn collect_missing_any_types(value: &Value, base: &DescriptorPool, out: &mut Vec<String>) {
    match value {
        Value::Object(map) => {
            if let Some(Value::String(type_url)) = map.get("@type")
                && let Some(name) = extract_type_url_name(type_url)
                && is_valid_message_name(name)
                && base.get_message_by_name(name).is_none()
            {
                out.push(name.to_owned());
            }
            for child in map.values() {
                collect_missing_any_types(child, base, out);
            }
        }
        Value::Array(items) => {
            for item in items {
                collect_missing_any_types(item, base, out);
            }
        }
        _ => {}
    }
}

fn synthetic_file_descriptor(full_name: &str) -> FileDescriptorProto {
    let (package, name) = match full_name.rsplit_once('.') {
        Some((pkg, msg)) => (Some(pkg.to_owned()), msg.to_owned()),
        None => (None, full_name.to_owned()),
    };
    FileDescriptorProto {
        name: Some(format!("__dxlink_unresolved_any/{full_name}.proto")),
        package,
        syntax: Some("proto3".to_owned()),
        message_type: vec![DescriptorProto {
            name: Some(name),
            ..Default::default()
        }],
        ..Default::default()
    }
}
