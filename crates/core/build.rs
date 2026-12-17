//! Generate the management wire contract from the same files as the Web client.
use std::{env, fs, path::PathBuf};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("cargo::rerun-if-changed=../../proto/motemq");
    println!("cargo::rerun-if-env-changed=PROTOC");
    let root = PathBuf::from("../../proto");
    let descriptor = PathBuf::from(env::var("OUT_DIR")?).join("motemq.admin.v1.bin");
    let mut config = prost_build::Config::new();
    if env::var_os("PROTOC").is_none() {
        config.protoc_executable(protoc_bin_vendored::protoc_bin_path()?);
    }
    config.file_descriptor_set_path(&descriptor);
    config.compile_protos(&[root.join("motemq/admin/v1/monitor.proto")], &[root])?;
    pbjson_build::Builder::new()
        .register_descriptors(&fs::read(descriptor)?)?
        .emit_fields()
        .build(&[".motemq.admin.v1"])?;
    Ok(())
}
