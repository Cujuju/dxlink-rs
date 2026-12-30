//! Integration tests for `dxlink-rs-build`.

use std::sync::LazyLock;

use prost_reflect::DescriptorPool;

static DESCRIPTOR_POOL: LazyLock<DescriptorPool> = LazyLock::new(|| {
    DescriptorPool::decode(
        include_bytes!(concat!(env!("OUT_DIR"), "/file_descriptor_set.bin")).as_ref(),
    )
    .expect("valid descriptor set")
});

/// Generated types and client for `acme.v1`.
pub mod acme {
    /// Version 1 of the `acme` package.
    pub mod v1 {
        include!(concat!(env!("OUT_DIR"), "/acme.v1.rs"));
    }
}

/// Generated types and client for `beta.v1`.
pub mod beta {
    /// Version 1 of the `beta` package.
    pub mod v1 {
        include!(concat!(env!("OUT_DIR"), "/beta.v1.rs"));
    }
}
