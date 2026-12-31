#![forbid(unsafe_code)]

use std::env;
use std::process::ExitCode;

use bookguard_core::BuildInfo;

const CLI_VERSION: &str = env!("CARGO_PKG_VERSION");
const GIT_SHA: &str = env!("BOOKGUARD_GIT_SHA");
const GIT_DIRTY_RAW: &str = env!("BOOKGUARD_GIT_DIRTY");

const HELP_TEXT: &str = "\
BookGuard — deterministic market-data integrity & L2 order-book engine

Usage:
  bookguard [OPTIONS]

Options:
  -V, --version   Print version and source revision metadata
  -h, --help      Print this help message";

#[must_use]
fn build_info() -> BuildInfo {
    let git_dirty = match GIT_DIRTY_RAW {
        "true" => Some(true),
        "false" => Some(false),
        _ => None,
    };

    BuildInfo {
        version: CLI_VERSION,
        git_sha: GIT_SHA,
        git_dirty,
    }
}

fn dispatch(args: &[String]) -> Result<String, String> {
    match args {
        [] => Ok(HELP_TEXT.to_owned()),
        [flag] if flag == "--version" || flag == "-V" || flag == "version" => {
            Ok(build_info().format_version_line())
        }
        [flag] if flag == "--help" || flag == "-h" || flag == "help" => Ok(HELP_TEXT.to_owned()),
        other => Err(format!(
            "bookguard: unrecognized arguments: {}\nRun `bookguard --help` for usage.",
            other.join(" ")
        )),
    }
}

fn main() -> ExitCode {
    let args: Vec<String> = env::args().skip(1).collect();
    match dispatch(&args) {
        Ok(output) => {
            println!("{output}");
            ExitCode::SUCCESS
        }
        Err(err) => {
            eprintln!("{err}");
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cli_and_core_share_workspace_version() {
        assert_eq!(CLI_VERSION, bookguard_core::version());
    }

    #[test]
    fn version_flag_emits_version_and_revision_metadata() {
        let out = dispatch(&["--version".to_owned()]).expect("version flag should succeed");
        assert!(out.starts_with(&format!("bookguard {} (", bookguard_core::version())));
        assert!(
            out.ends_with(", clean)") || out.ends_with(", dirty)") || out.ends_with(", unknown)"),
            "unexpected version format: {out}"
        );
    }

    #[test]
    fn short_version_and_help_flags_succeed() {
        let short_v = dispatch(&["-V".to_owned()]).expect("-V should succeed");
        let long_v = dispatch(&["--version".to_owned()]).expect("--version should succeed");
        assert_eq!(short_v, long_v);

        let help = dispatch(&["--help".to_owned()]).expect("--help should succeed");
        assert!(help.contains("Usage:"));
    }

    #[test]
    fn unknown_flag_returns_error() {
        let err = dispatch(&["--not-a-flag".to_owned()]).expect_err("unknown flag must fail");
        assert!(err.contains("unrecognized arguments"));
    }
}
