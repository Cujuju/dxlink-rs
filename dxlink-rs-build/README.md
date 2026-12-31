# dxlink-rs-build

`prost-build` service generator for typed dxLink protobuf RPC clients. The generated code uses
[`dxlink-rs`](https://crates.io/crates/dxlink-rs) with its `protobuf` feature.

**Early alpha.** It has unit and end-to-end tests, but no real application has used it yet.
Unofficial, and not affiliated with or endorsed by dxFeed.

For a protobuf service `acme.v1.EntryService`, `ServiceGenerator` emits a `Clone`
struct `EntryServiceClient` with `SERVICE_NAME`, `new`, and one typed method per
unary, server-streaming, and bidirectional-streaming RPC. Methods colliding with
inherent items (`new`, `SERVICE_NAME`) are suffixed with `_`. Client-streaming RPCs
emit `compile_error!` by default, or are omitted with `.skip_unsupported_methods(true)`.

Messages must implement `prost_reflect::ReflectMessage` (via `prost-reflect-build`).

```toml
[dependencies]
dxlink-rs = { version = "=0.4.0-alpha.2", features = ["protobuf"] }
prost = "0.14"
prost-reflect = { version = "0.16", features = ["derive"] }

[build-dependencies]
dxlink-rs-build = "=0.1.0-alpha.1"
prost-build = "0.14"
prost-reflect-build = "0.16"
```

```rust,no_run
// build.rs
fn main() -> Result<(), Box<dyn std::error::Error>> {
    let protos = &["proto/acme/v1/entry.proto"];
    let includes = &["proto"];

    let mut config = prost_build::Config::new();
    prost_reflect_build::Builder::new()
        .descriptor_pool("crate::DESCRIPTOR_POOL")
        .configure(&mut config, protos, includes)?;

    config
        .skip_protoc_run()
        .service_generator(Box::new(dxlink_rs_build::ServiceGenerator::new()))
        .compile_protos(protos, includes)?;
    Ok(())
}
```

```rust,ignore
// src/lib.rs
static DESCRIPTOR_POOL: std::sync::LazyLock<prost_reflect::DescriptorPool> =
    std::sync::LazyLock::new(|| {
        prost_reflect::DescriptorPool::decode(
            include_bytes!(concat!(env!("OUT_DIR"), "/file_descriptor_set.bin")).as_ref(),
        )
        .expect("valid descriptor set")
    });

pub mod acme {
    pub mod v1 {
        include!(concat!(env!("OUT_DIR"), "/acme.v1.rs"));
    }
}
```
