#![forbid(unsafe_code)]

use std::path::Path;
use std::process::Command;

fn git_output(args: &[&str]) -> Option<String> {
    let output = Command::new("git").args(args).output().ok()?;
    if !output.status.success() {
        return None;
    }
    String::from_utf8(output.stdout).ok()
}

fn emit_rerun_if_git_path_exists(rel: &str) {
    if let Some(raw) = git_output(&["rev-parse", "--git-path", rel]) {
        let path_str = raw.trim();
        if !path_str.is_empty() && Path::new(path_str).exists() {
            println!("cargo::rerun-if-changed={path_str}");
        }
    }
}

fn main() {
    println!("cargo::rerun-if-changed=build.rs");
    println!("cargo::rerun-if-changed=Cargo.toml");
    println!("cargo::rerun-if-changed=src");
    println!("cargo::rerun-if-changed=../bookguard-core/src");

    emit_rerun_if_git_path_exists("HEAD");
    emit_rerun_if_git_path_exists("index");
    if let Some(sym_ref) = git_output(&["rev-parse", "--symbolic-full-name", "HEAD"]) {
        let trimmed = sym_ref.trim();
        if !trimmed.is_empty() && trimmed != "HEAD" {
            emit_rerun_if_git_path_exists(trimmed);
        }
    }

    let git_sha = git_output(&["rev-parse", "--short=12", "HEAD"])
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "unknown".to_owned());

    let git_dirty = match git_output(&["status", "--porcelain", "--untracked-files=normal"]) {
        Some(status) => {
            if status.trim().is_empty() {
                "false"
            } else {
                "true"
            }
        }
        None => "unknown",
    };

    println!("cargo::rustc-env=BOOKGUARD_GIT_SHA={git_sha}");
    println!("cargo::rustc-env=BOOKGUARD_GIT_DIRTY={git_dirty}");
}
