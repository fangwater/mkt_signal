use std::error::Error;
use std::fs;
use std::path::{Path, PathBuf};

fn track_protos(dir: &Path) -> std::io::Result<()> {
    println!("cargo:rerun-if-changed={}", dir.display());
    for entry in fs::read_dir(dir)? {
        let path = entry?.path();
        if path.is_dir() {
            track_protos(&path)?;
        } else if path.extension().is_some_and(|ext| ext == "proto") {
            println!("cargo:rerun-if-changed={}", path.display());
        }
    }
    Ok(())
}

fn main() -> Result<(), Box<dyn Error>> {
    let root = PathBuf::from("proto");
    let google = protoc_bin_vendored::include_path()?;
    track_protos(&root)?;
    track_protos(&google)?;
    let out = PathBuf::from(std::env::var_os("OUT_DIR").ok_or("missing OUT_DIR")?);
    let mut config = prost_build::Config::new();
    // Authentication fields can appear several levels below an envelope.
    config.skip_debug(["."]);
    config
        .protoc_executable(protoc_bin_vendored::protoc_bin_path()?)
        .file_descriptor_set_path(out.join("webapi_descriptor.bin"))
        .include_file("packages.rs")
        .disable_comments([".account_authorization_2.AccountPasswordChangeRoutineClient"])
        .compile_protos(
            &[
                root.join("WebAPI/webapi_2.proto"),
                root.join("WebAPI/order_statuses_2.proto"),
                root.join("WebAPI/order_side_2.proto"),
            ],
            &[root, google],
        )?;
    Ok(())
}
