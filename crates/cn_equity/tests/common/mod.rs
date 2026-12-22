use std::path::PathBuf;
use std::process::Command;

/// Builds a fake vendor library from `tests/<source>` and the official headers.
pub fn build_fake(source: &str) -> PathBuf {
    let output = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join(format!("lib{source}.so"));
    let status = Command::new("c++")
        .args(["-std=c++17", "-shared", "-fPIC", "-pthread", "-isystem"])
        .arg(env!("EMT_SDK_DIR"))
        .arg(format!("{}/tests/{source}.cpp", env!("CARGO_MANIFEST_DIR")))
        .arg("-o")
        .arg(&output)
        .status()
        .expect("run c++");
    assert!(status.success());
    output
}
