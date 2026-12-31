use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};

use futures_util::{Stream, StreamExt};
use prost_reflect::{
    DescriptorPool, DynamicMessage, MethodDescriptor, ReflectMessage, ServiceDescriptor,
};

use crate::core::DXLinkClient;
use crate::rpc::{CallOptions, RpcError, RpcOptions, RpcService};

use super::codec::{ResponseDecoder, ResponsePool, encode_dynamic, encode_typed};
use super::{MessageStream, MethodKind, ProtobufError, ServiceOptions};

fn method_kind(method: &MethodDescriptor) -> MethodKind {
    match (method.is_client_streaming(), method.is_server_streaming()) {
        (false, false) => MethodKind::Unary,
        (false, true) => MethodKind::ServerStreaming,
        (true, false) => MethodKind::ClientStreaming,
        (true, true) => MethodKind::BidiStreaming,
    }
}

/// Protobuf RPC client backed by runtime [`ServiceDescriptor`] metadata.
#[derive(Clone)]
pub struct DynamicService {
    rpc: RpcService,
    service: ServiceDescriptor,
    options: Arc<ServiceOptions>,
    pool: Arc<ResponsePool>,
}

impl DynamicService {
    /// Binds `service` to `client` with `options`.
    ///
    /// Fails on client-streaming methods unless `skip_unsupported_methods` is set,
    /// and on registry descriptor conflicts.
    pub fn new(
        client: Arc<dyn DXLinkClient>,
        service: ServiceDescriptor,
        options: ServiceOptions,
    ) -> Result<Self, ProtobufError> {
        if !options.skip_unsupported_methods {
            for method in service.methods() {
                if method_kind(&method) == MethodKind::ClientStreaming {
                    return Err(ProtobufError::UnsupportedMethodKind {
                        service: service.full_name().to_owned(),
                        method: method.name().to_owned(),
                        method_kind: MethodKind::ClientStreaming,
                    });
                }
            }
        }
        let pool = ResponsePool::new(service.parent_pool(), &options.registry)
            .map_err(ProtobufError::Registry)?;
        let rpc = RpcService::new(
            client,
            service.full_name(),
            RpcOptions {
                log_level: options.log_level,
            },
        );
        Ok(Self {
            rpc,
            service,
            options: Arc::new(options),
            pool: Arc::new(pool),
        })
    }

    /// Returns the underlying protobuf [`ServiceDescriptor`].
    pub fn descriptor(&self) -> &ServiceDescriptor {
        &self.service
    }

    /// Iterates over the callable methods of this service.
    pub fn methods(&self) -> impl Iterator<Item = MethodDescriptor> {
        self.service
            .methods()
            .filter(|m| method_kind(m) != MethodKind::ClientStreaming)
    }

    /// Invokes a unary or server-streaming method by its proto name.
    pub fn call(
        &self,
        method: &str,
        request: DynamicMessage,
        options: CallOptions,
    ) -> Result<MessageStream<DynamicMessage>, ProtobufError> {
        let method_desc = self.resolve_method(method, false)?;
        let payload = match encode_dynamic(
            &request,
            &method_desc.input(),
            &self.options.json_write,
            self.service.full_name(),
            method,
        ) {
            Ok(payload) => payload,
            Err(err) => return Ok(MessageStream::immediate_error(err)),
        };
        let inner = self.rpc.call_single_value(method, payload, options);
        Ok(MessageStream::active(inner, self.decoder_for(&method_desc)))
    }

    /// Invokes a bidirectional-streaming method by its proto name.
    pub fn bidi_streaming(
        &self,
        method: &str,
        input: impl Stream<Item = DynamicMessage> + Send + 'static,
    ) -> Result<MessageStream<DynamicMessage>, ProtobufError> {
        let method_desc = self.resolve_method(method, true)?;
        let expected_input = method_desc.input();
        let json_write = self.options.json_write.clone();
        let service_name = self.service.full_name().to_owned();
        let method_name = method.to_owned();
        let mapped = input.map(move |req| {
            encode_dynamic(
                &req,
                &expected_input,
                &json_write,
                &service_name,
                &method_name,
            )
            .map_err(|err| RpcError::Input(Box::new(err)))
        });
        let inner = self.rpc.call_stream_value(method, mapped);
        Ok(MessageStream::active(inner, self.decoder_for(&method_desc)))
    }

    fn resolve_method(
        &self,
        method: &str,
        want_bidi: bool,
    ) -> Result<MethodDescriptor, ProtobufError> {
        let service = self.service.full_name();
        let Some(desc) = self.service.methods().find(|m| m.name() == method) else {
            return Err(ProtobufError::UnknownMethod {
                service: service.to_owned(),
                method: method.to_owned(),
            });
        };
        let kind = method_kind(&desc);
        if kind == MethodKind::ClientStreaming {
            return Err(ProtobufError::UnsupportedMethodKind {
                service: service.to_owned(),
                method: method.to_owned(),
                method_kind: kind,
            });
        }
        if (kind == MethodKind::BidiStreaming) != want_bidi {
            return Err(ProtobufError::WrongMethodKind {
                service: service.to_owned(),
                method: method.to_owned(),
                method_kind: kind,
            });
        }
        Ok(desc)
    }

    fn decoder_for(&self, method: &MethodDescriptor) -> ResponseDecoder<DynamicMessage> {
        ResponseDecoder {
            pool: Arc::clone(&self.pool),
            message_name: method.output().full_name().to_owned(),
            service_name: self.service.full_name().to_owned(),
            method_name: method.name().to_owned(),
            ignore_unknown_fields: self.options.ignore_unknown_fields,
            keep_unresolved_any: self.options.keep_unresolved_any,
            convert: Ok,
        }
    }
}

/// Typed protobuf RPC client for `prost` messages implementing [`ReflectMessage`].
#[derive(Clone)]
pub struct ServiceClient {
    rpc: RpcService,
    service_name: Arc<str>,
    options: Arc<ServiceOptions>,
    pools: Arc<Mutex<HashMap<String, Arc<ResponsePool>>>>,
}

impl ServiceClient {
    /// Creates a typed client for the fully qualified proto `service_name`.
    pub fn new(
        client: Arc<dyn DXLinkClient>,
        service_name: impl Into<String>,
        options: ServiceOptions,
    ) -> Self {
        let service_name: String = service_name.into();
        let rpc = RpcService::new(
            client,
            service_name.as_str(),
            RpcOptions {
                log_level: options.log_level,
            },
        );
        Self {
            rpc,
            service_name: Arc::from(service_name),
            options: Arc::new(options),
            pools: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    /// Invokes a unary RPC method.
    pub fn unary<Req, Res>(
        &self,
        method: &str,
        request: Req,
        options: CallOptions,
    ) -> MessageStream<Res>
    where
        Req: prost::Message + ReflectMessage,
        Res: prost::Message + ReflectMessage + Default,
    {
        self.single_request(method, &request, options)
    }

    /// Invokes a server-streaming RPC method.
    pub fn server_streaming<Req, Res>(
        &self,
        method: &str,
        request: Req,
        options: CallOptions,
    ) -> MessageStream<Res>
    where
        Req: prost::Message + ReflectMessage,
        Res: prost::Message + ReflectMessage + Default,
    {
        self.single_request(method, &request, options)
    }

    /// Invokes a bidirectional-streaming RPC method.
    pub fn bidi_streaming<Req, Res>(
        &self,
        method: &str,
        input: impl Stream<Item = Req> + Send + 'static,
    ) -> MessageStream<Res>
    where
        Req: prost::Message + ReflectMessage + Send + 'static,
        Res: prost::Message + ReflectMessage + Default,
    {
        let decoder = match self.decoder_for::<Res>(method) {
            Ok(decoder) => decoder,
            Err(err) => return MessageStream::immediate_error(err),
        };
        let json_write = self.options.json_write.clone();
        let service_name = self.service_name.to_string();
        let method_name = method.to_owned();
        let mapped = input.map(move |req| {
            encode_typed(&req, &json_write, &service_name, &method_name)
                .map_err(|err| RpcError::Input(Box::new(err)))
        });
        MessageStream::active(self.rpc.call_stream_value(method, mapped), decoder)
    }

    fn single_request<Req, Res>(
        &self,
        method: &str,
        request: &Req,
        options: CallOptions,
    ) -> MessageStream<Res>
    where
        Req: prost::Message + ReflectMessage,
        Res: prost::Message + ReflectMessage + Default,
    {
        let decoder = match self.decoder_for::<Res>(method) {
            Ok(decoder) => decoder,
            Err(err) => return MessageStream::immediate_error(err),
        };
        let payload = match encode_typed(
            request,
            &self.options.json_write,
            &self.service_name,
            method,
        ) {
            Ok(payload) => payload,
            Err(err) => return MessageStream::immediate_error(err),
        };
        MessageStream::active(
            self.rpc.call_single_value(method, payload, options),
            decoder,
        )
    }

    fn decoder_for<Res>(&self, method: &str) -> Result<ResponseDecoder<Res>, ProtobufError>
    where
        Res: prost::Message + ReflectMessage + Default,
    {
        let desc = Res::default().descriptor();
        let msg_name = desc.full_name().to_owned();
        let pool = self.pool_for(&msg_name, desc.parent_pool())?;
        Ok(ResponseDecoder {
            pool,
            message_name: msg_name,
            service_name: self.service_name.to_string(),
            method_name: method.to_owned(),
            ignore_unknown_fields: self.options.ignore_unknown_fields,
            keep_unresolved_any: self.options.keep_unresolved_any,
            convert: |dynamic| dynamic.transcode_to::<Res>(),
        })
    }

    fn pool_for(
        &self,
        msg_name: &str,
        base: &DescriptorPool,
    ) -> Result<Arc<ResponsePool>, ProtobufError> {
        if let Some(pool) = self
            .pools
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(msg_name)
            .cloned()
        {
            return Ok(pool);
        }
        let built = Arc::new(
            ResponsePool::new(base, &self.options.registry).map_err(ProtobufError::Registry)?,
        );
        let winner = {
            let mut guard = self.pools.lock().unwrap_or_else(PoisonError::into_inner);
            Arc::clone(
                guard
                    .entry(msg_name.to_owned())
                    .or_insert_with(|| Arc::clone(&built)),
            )
        };
        drop(built);
        Ok(winner)
    }
}
