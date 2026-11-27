use std::path::PathBuf;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let manifest_dir = PathBuf::from(std::env::var("CARGO_MANIFEST_DIR")?);
    let proto_root = manifest_dir.join("../../proto");
    let proto_root = proto_root.canonicalize()?;

    let files = [
        proto_root.join("quant/v1/market.proto"),
        proto_root.join("quant/v1/gateway.proto"),
    ];

    for f in &files {
        println!("cargo:rerun-if-changed={}", f.display());
    }

    // protox is a pure-Rust protobuf compiler: no `protoc` binary is needed,
    // which keeps the build reproducible on machines without protobuf tooling.
    let descriptors = protox::compile(&files, [&proto_root])?;

    prost_build::Config::new()
        .compile_fds(descriptors)
        .map_err(|e| format!("prost-build failed: {e}"))?;

    Ok(())
}
