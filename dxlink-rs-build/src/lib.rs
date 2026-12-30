//! `prost-build` service generator for typed dxLink protobuf RPC clients.

use std::fmt::Write as _;

use prost_build::{Comments, Method, Service};

/// Generates typed dxLink protobuf RPC clients for `prost-build`.
///
/// For each protobuf service `<Name>`, emits a `Clone` struct `<Name>Client` with
/// `SERVICE_NAME`, `new`, and one typed method per unary, server-streaming, and
/// bidirectional-streaming RPC. Methods colliding with inherent items (`new`,
/// `SERVICE_NAME`) are suffixed with `_`. Client-streaming methods emit
/// `compile_error!` unless [`Self::skip_unsupported_methods`] is set.
#[derive(Clone, Debug, Default)]
pub struct ServiceGenerator {
    skip_unsupported_methods: bool,
}

impl ServiceGenerator {
    /// Creates a generator with default settings.
    pub fn new() -> Self {
        Self::default()
    }

    /// When `true`, omits client-streaming methods instead of emitting `compile_error!`.
    pub fn skip_unsupported_methods(mut self, yes: bool) -> Self {
        self.skip_unsupported_methods = yes;
        self
    }
}

impl prost_build::ServiceGenerator for ServiceGenerator {
    fn generate(&mut self, service: Service, buf: &mut String) {
        let full_name = if service.package.is_empty() {
            service.proto_name.clone()
        } else {
            format!("{}.{}", service.package, service.proto_name)
        };
        let client = format!("{}Client", service.name.trim_start_matches("r#"));
        let allow_doc = "#[allow(rustdoc::broken_intra_doc_links, rustdoc::bare_urls, rustdoc::invalid_html_tags)]";

        buf.push('\n');
        emit_doc_comments(&service.comments, "", buf);
        let _ = write!(
            buf,
            "{allow_doc}\n\
             #[derive(::std::clone::Clone)]\n\
             pub struct {client} {{\n\
                 inner: ::dxlink_rs::protobuf::ServiceClient,\n\
             }}\n\
             {allow_doc}\n\
             impl {client} {{\n\
                 /// Fully qualified protobuf service name.\n\
                 pub const SERVICE_NAME: &'static str = {full_name:?};\n\
                 /// Creates a client bound to `client` and `options`.\n\
                 pub fn new(\n\
                     client: ::std::sync::Arc<dyn ::dxlink_rs::core::DXLinkClient>,\n\
                     options: ::dxlink_rs::protobuf::ServiceOptions,\n\
                 ) -> Self {{\n\
                     Self {{ inner: ::dxlink_rs::protobuf::ServiceClient::new(client, Self::SERVICE_NAME, options) }}\n\
                 }}\n"
        );
        for method in &service.methods {
            emit_method(&full_name, method, self.skip_unsupported_methods, buf);
        }
        buf.push_str("}\n");
    }
}

fn emit_method(full_name: &str, method: &Method, skip_unsupported: bool, buf: &mut String) {
    if method.client_streaming && !method.server_streaming {
        if !skip_unsupported {
            let msg = format!(
                "dxLink does not support the client_streaming interaction model required by {full_name}/{}",
                method.proto_name
            );
            let _ = writeln!(buf, "    ::std::compile_error!({msg:?});");
        }
        return;
    }

    let fn_name = match method.name.as_str() {
        "new" | "SERVICE_NAME" => format!("{}_", method.name),
        other => other.to_owned(),
    };
    let (wire, req, res) = (&method.proto_name, &method.input_type, &method.output_type);
    emit_doc_comments(&method.comments, "    ", buf);

    match (method.client_streaming, method.server_streaming) {
        (false, ss) => {
            let call = if ss { "server_streaming" } else { "unary" };
            let _ = write!(
                buf,
                "    pub fn {fn_name}(&self, request: {req}, options: ::dxlink_rs::rpc::CallOptions) -> ::dxlink_rs::protobuf::MessageStream<{res}> {{\n\
                         self.inner.{call}({wire:?}, request, options)\n\
                     }}\n"
            );
        }
        (true, true) => {
            let _ = write!(
                buf,
                "    pub fn {fn_name}(&self, requests: impl ::dxlink_rs::protobuf::Stream<Item = {req}> + ::std::marker::Send + 'static) -> ::dxlink_rs::protobuf::MessageStream<{res}> {{\n\
                         self.inner.bidi_streaming({wire:?}, requests)\n\
                     }}\n"
            );
        }
        (true, false) => {}
    }
}

fn emit_doc_comments(comments: &Comments, indent: &str, buf: &mut String) {
    let sep = usize::from(!comments.leading.is_empty() && !comments.trailing.is_empty());
    let lines = comments
        .leading
        .iter()
        .map(String::as_str)
        .chain(std::iter::repeat_n("", sep))
        .chain(comments.trailing.iter().map(String::as_str));

    let mut fence: Option<(char, usize)> = None;
    let mut in_indented = false;

    for raw in lines {
        let line = raw.strip_suffix('\r').unwrap_or(raw);
        let line = line.strip_prefix(' ').unwrap_or(line);

        if let Some((ch, len)) = fence {
            if is_closing_fence(line, ch, len) {
                fence = None;
            }
            push_doc(indent, line, buf);
        } else if let Some((spaces, ch, len)) = parse_opening_fence(line) {
            if in_indented {
                push_doc(indent, "~~~", buf);
                in_indented = false;
            }
            let open = format!("{}{}text", &line[..spaces], ch.to_string().repeat(len));
            push_doc(indent, &open, buf);
            fence = Some((ch, len));
        } else if let Some(stripped) = line
            .strip_prefix("    ")
            .or_else(|| line.strip_prefix('\t'))
        {
            if !in_indented {
                push_doc(indent, "~~~text", buf);
                in_indented = true;
            }
            push_doc(indent, stripped, buf);
        } else {
            if in_indented {
                push_doc(indent, "~~~", buf);
                in_indented = false;
            }
            push_doc(indent, line, buf);
        }
    }
    if in_indented {
        push_doc(indent, "~~~", buf);
    }
    if let Some((ch, len)) = fence {
        push_doc(indent, &ch.to_string().repeat(len), buf);
    }
}

fn push_doc(indent: &str, line: &str, buf: &mut String) {
    let _ = writeln!(buf, "{indent}#[doc = {line:?}]");
}

fn parse_opening_fence(line: &str) -> Option<(usize, char, usize)> {
    let spaces = line.bytes().take_while(|&b| b == b' ').count();
    let rest = (spaces <= 3).then(|| &line[spaces..])?;
    let ch = rest.chars().next().filter(|&c| c == '`' || c == '~')?;
    let len = rest.chars().take_while(|&c| c == ch).count();
    (len >= 3 && (ch != '`' || !rest[len..].contains('`'))).then_some((spaces, ch, len))
}

fn is_closing_fence(line: &str, ch: char, min_len: usize) -> bool {
    let spaces = line.bytes().take_while(|&b| b == b' ').count();
    if spaces > 3 {
        return false;
    }
    let rest = &line[spaces..];
    let len = rest.chars().take_while(|&c| c == ch).count();
    len >= min_len && rest[len..].trim().is_empty()
}

#[cfg(test)]
mod tests {
    use prost_build::ServiceGenerator as _;

    use super::*;

    fn method(name: &str, proto_name: &str, cs: bool, ss: bool) -> Method {
        Method {
            name: name.to_owned(),
            proto_name: proto_name.to_owned(),
            comments: Comments::default(),
            input_type: "Req".to_owned(),
            output_type: "Res".to_owned(),
            input_proto_type: ".acme.v1.Req".to_owned(),
            output_proto_type: ".acme.v1.Res".to_owned(),
            options: Default::default(),
            client_streaming: cs,
            server_streaming: ss,
        }
    }

    fn service(package: &str, methods: Vec<Method>) -> Service {
        Service {
            name: "EntryService".to_owned(),
            proto_name: "EntryService".to_owned(),
            package: package.to_owned(),
            comments: Comments::default(),
            methods,
            options: Default::default(),
        }
    }

    #[test]
    fn client_streaming_default_and_skip() {
        let mut buf = String::new();
        ServiceGenerator::new().generate(
            service("acme.v1", vec![method("upload", "Upload", true, false)]),
            &mut buf,
        );
        assert!(buf.contains(
            r#"compile_error!("dxLink does not support the client_streaming interaction model required by acme.v1.EntryService/Upload")"#
        ));

        let mut skipped = String::new();
        ServiceGenerator::new()
            .skip_unsupported_methods(true)
            .generate(
                service(
                    "acme.v1",
                    vec![
                        method("issue_order", "IssueOrder", false, false),
                        method("upload", "Upload", true, false),
                    ],
                ),
                &mut skipped,
            );
        assert!(skipped.contains("pub fn issue_order("));
        assert!(!skipped.contains("compile_error!"));
        assert!(!skipped.contains("Upload"));
    }

    #[test]
    fn empty_package_collisions_keywords_and_comments() {
        let mut svc = service(
            "",
            vec![
                method("new", "New", false, false),
                method("r#type", "Type", false, false),
            ],
        );
        svc.comments.leading = vec![
            r#" Quote "here", backslash \ and close */"#.to_owned(),
            " ```rust".to_owned(),
            " let x = invalid_rust( ;".to_owned(),
            " ```".to_owned(),
            "     indented_code( ;".to_owned(),
        ];
        let mut buf = String::new();
        ServiceGenerator::new().generate(svc, &mut buf);
        assert!(buf.contains(r#"pub const SERVICE_NAME: &'static str = "EntryService";"#));
        assert!(buf.contains("pub fn new_("));
        assert!(buf.contains(r#"self.inner.unary("New", request, options)"#));
        assert!(buf.contains("pub fn r#type("));
        assert!(buf.contains(r#"self.inner.unary("Type", request, options)"#));
        assert!(buf.contains(r#"#[doc = "```text"]"#));
        assert!(buf.contains(r#"#[doc = "~~~text"]"#));
        assert!(!buf.contains("```rust"));
    }
}
