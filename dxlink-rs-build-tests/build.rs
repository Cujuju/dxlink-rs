use std::{env, fs, path::PathBuf};

use prost::Message as _;
use prost_types::field_descriptor_proto::{Label, Type};
use prost_types::source_code_info::Location;
use prost_types::{
    DescriptorProto, FieldDescriptorProto, FileDescriptorProto, FileDescriptorSet,
    MethodDescriptorProto, ServiceDescriptorProto, SourceCodeInfo,
};

fn field(name: &str, number: i32, ty: Type) -> FieldDescriptorProto {
    FieldDescriptorProto {
        name: Some(name.to_owned()),
        number: Some(number),
        label: Some(Label::Optional as i32),
        r#type: Some(ty as i32),
        ..Default::default()
    }
}

fn rpc(name: &str, input: &str, output: &str, cs: bool, ss: bool) -> MethodDescriptorProto {
    MethodDescriptorProto {
        name: Some(name.to_owned()),
        input_type: Some(input.to_owned()),
        output_type: Some(output.to_owned()),
        client_streaming: Some(cs),
        server_streaming: Some(ss),
        ..Default::default()
    }
}

fn loc(path: &[i32], leading: Option<&str>) -> Location {
    Location {
        path: path.to_vec(),
        leading_comments: leading.map(str::to_owned),
        ..Default::default()
    }
}

fn build_descriptor_set() -> FileDescriptorSet {
    let req = ".acme.v1.OrderRequest";
    let res = ".acme.v1.OrderResponse";
    let acme = FileDescriptorProto {
        name: Some("acme/v1/orders.proto".to_owned()),
        package: Some("acme.v1".to_owned()),
        syntax: Some("proto3".to_owned()),
        message_type: vec![
            DescriptorProto {
                name: Some("OrderRequest".to_owned()),
                field: vec![field("order_id", 1, Type::Int64)],
                nested_type: vec![DescriptorProto {
                    name: Some("Meta".to_owned()),
                    field: vec![field("tag", 1, Type::String)],
                    ..Default::default()
                }],
                ..Default::default()
            },
            DescriptorProto {
                name: Some("OrderResponse".to_owned()),
                field: vec![
                    field("order_id", 1, Type::Int64),
                    field("note", 2, Type::String),
                ],
                ..Default::default()
            },
        ],
        service: vec![ServiceDescriptorProto {
            name: Some("OrderService".to_owned()),
            method: vec![
                rpc("IssueOrder", req, res, false, false),
                rpc("WatchOrders", req, res, false, true),
                rpc("ChatOrders", req, res, true, true),
                rpc("UploadOrders", req, res, true, false),
                rpc("Type", ".acme.v1.OrderRequest.Meta", res, false, false),
                rpc("New", req, res, false, false),
            ],
            ..Default::default()
        }],
        source_code_info: Some(SourceCodeInfo {
            location: vec![
                loc(&[4, 0], None),
                loc(&[4, 0, 2, 0], None),
                loc(&[4, 0, 3, 0], None),
                loc(&[4, 0, 3, 0, 2, 0], None),
                loc(&[4, 1], None),
                loc(&[4, 1, 2, 0], None),
                loc(&[4, 1, 2, 1], None),
                loc(
                    &[6, 0],
                    Some(
                        " Service \"q\", \\bs\\ and */.\n ```rust\n bad {{\n ```\n     indented {{\n",
                    ),
                ),
                loc(
                    &[6, 0, 2, 0],
                    Some(" Unary \"q\" \\ and */.\n ```\n bare bad {{\n ```\n"),
                ),
                loc(&[6, 0, 2, 1], None),
                loc(&[6, 0, 2, 2], None),
                loc(&[6, 0, 2, 3], None),
                loc(&[6, 0, 2, 4], None),
                loc(&[6, 0, 2, 5], None),
            ],
        }),
        ..Default::default()
    };

    let beta = FileDescriptorProto {
        name: Some("beta/v1/echo.proto".to_owned()),
        package: Some("beta.v1".to_owned()),
        syntax: Some("proto3".to_owned()),
        message_type: vec![
            DescriptorProto {
                name: Some("Ping".to_owned()),
                field: vec![field("text", 1, Type::String)],
                ..Default::default()
            },
            DescriptorProto {
                name: Some("Pong".to_owned()),
                field: vec![field("text", 1, Type::String)],
                ..Default::default()
            },
        ],
        service: vec![ServiceDescriptorProto {
            name: Some("EchoService".to_owned()),
            method: vec![rpc("Echo", ".beta.v1.Ping", ".beta.v1.Pong", false, false)],
            ..Default::default()
        }],
        ..Default::default()
    };

    FileDescriptorSet {
        file: vec![acme, beta],
    }
}

fn main() {
    let fds_path =
        PathBuf::from(env::var_os("OUT_DIR").expect("OUT_DIR")).join("file_descriptor_set.bin");
    fs::write(&fds_path, build_descriptor_set().encode_to_vec()).expect("write descriptor set");

    let protos = &["acme/v1/orders.proto", "beta/v1/echo.proto"];
    let mut config = prost_build::Config::new();
    config.skip_protoc_run();
    prost_reflect_build::Builder::new()
        .file_descriptor_set_path(&fds_path)
        .descriptor_pool("crate::DESCRIPTOR_POOL")
        .configure(&mut config, protos, &[] as &[&str])
        .expect("configure prost-reflect-build");

    config
        .service_generator(Box::new(
            dxlink_rs_build::ServiceGenerator::new().skip_unsupported_methods(true),
        ))
        .compile_protos(protos, &[] as &[&str])
        .expect("compile protos");
}
