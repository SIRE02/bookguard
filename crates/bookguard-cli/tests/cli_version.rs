#![forbid(unsafe_code)]

use std::process::Command;

#[test]
fn binary_version_flag_matches_workspace_and_exits_zero() {
    let bin = env!("CARGO_BIN_EXE_bookguard");
    let output = Command::new(bin)
        .arg("--version")
        .output()
        .expect("failed to execute bookguard binary");

    assert!(
        output.status.success(),
        "bookguard --version failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );

    let stdout = String::from_utf8(output.stdout).expect("stdout must be UTF-8");
    let line = stdout.trim();
    assert!(
        line.starts_with(&format!("bookguard {} (", bookguard_core::version())),
        "unexpected --version output: {line}"
    );
    assert!(
        line.ends_with(", clean)") || line.ends_with(", dirty)") || line.ends_with(", unknown)"),
        "missing clean/dirty metadata in --version output: {line}"
    );
}

#[test]
fn binary_rejects_unknown_argument() {
    let bin = env!("CARGO_BIN_EXE_bookguard");
    let output = Command::new(bin)
        .arg("--definitely-unknown")
        .output()
        .expect("failed to execute bookguard binary");

    assert!(!output.status.success());
    let stderr = String::from_utf8(output.stderr).expect("stderr must be UTF-8");
    assert!(stderr.contains("unrecognized arguments"));
}
