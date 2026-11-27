//! Generated protobuf types (package `quant.v1`, see `proto/quant/v1/*.proto`).
//!
//! The schema is compiled at build time with `protox`, a pure-Rust protobuf
//! compiler, so no `protoc` installation is required.

#[allow(clippy::all, rustdoc::all)]
pub mod quant {
    pub mod v1 {
        include!(concat!(env!("OUT_DIR"), "/quant.v1.rs"));
    }
}

pub use quant::v1 as v1;
