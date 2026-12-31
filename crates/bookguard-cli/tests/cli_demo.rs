#![forbid(unsafe_code)]

use std::process::Command;

use bookguard_core::{FaultMode, FaultSuiteReport};

fn bookguard_bin() -> &'static str {
    env!("CARGO_BIN_EXE_bookguard")
}

#[test]
fn cli_demo_default_runs_all_six_modes_offline_with_pass_verdict() {
    let out = Command::new(bookguard_bin())
        .arg("demo")
        .output()
        .expect("run bookguard demo");

    assert!(
        out.status.success(),
        "bookguard demo failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );

    let stdout = String::from_utf8(out.stdout).expect("valid utf-8 stdout");
    for mode in FaultMode::ALL {
        assert!(
            stdout.contains(mode.slug()),
            "demo output missing mode {}: {stdout}",
            mode.slug()
        );
    }
    assert!(stdout.contains("6/6 detected"));
    assert!(stdout.contains("6/6 recovered"));
    assert!(stdout.contains("non_live_leaks=0"));
    assert!(stdout.contains("deterministic=true"));
    assert!(stdout.contains("verdict=PASS"));
}

#[test]
fn cli_demo_json_is_bit_identical_across_runs_with_zero_non_live_leaks() {
    let run_a = Command::new(bookguard_bin())
        .args(["demo", "--json"])
        .output()
        .expect("run bookguard demo --json #1");
    let run_b = Command::new(bookguard_bin())
        .args(["demo", "--json"])
        .output()
        .expect("run bookguard demo --json #2");

    assert!(run_a.status.success());
    assert!(run_b.status.success());
    assert_eq!(
        run_a.stdout, run_b.stdout,
        "two offline demo runs must be byte-for-byte identical"
    );

    let report: FaultSuiteReport =
        serde_json::from_slice(&run_a.stdout).expect("valid FaultSuiteReport JSON");
    assert_eq!(report.scenarios_run, 6);
    assert_eq!(report.faults_detected, 6);
    assert_eq!(report.faults_recovered, 6);
    assert_eq!(report.total_non_live_leaks, 0);
    assert!(report.all_deterministic);
    assert!(report.all_passed);
    assert_eq!(report.scenarios.len(), 6);
}

#[test]
fn cli_demo_filters_single_mode_with_custom_seed_and_symbol() {
    let out = Command::new(bookguard_bin())
        .args([
            "demo",
            "--mode",
            "crossed-book",
            "--seed",
            "42",
            "--symbol",
            "ETH/USD",
            "--json",
        ])
        .output()
        .expect("run filtered bookguard demo");

    assert!(
        out.status.success(),
        "filtered demo failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );

    let report: FaultSuiteReport =
        serde_json::from_slice(&out.stdout).expect("valid filtered FaultSuiteReport JSON");
    assert_eq!(report.symbol, "ETH/USD");
    assert_eq!(report.seed, 42);
    assert_eq!(report.scenarios_run, 1);
    assert!(report.all_passed);

    let sc = &report.scenarios[0];
    assert_eq!(sc.mode, FaultMode::CrossedBook);
    assert_eq!(sc.replay.stats.checksum_mismatches, 0);
    assert_eq!(sc.replay.stats.crossed_books, 1);
    assert_eq!(sc.replay.stats.non_live_quotes_emitted, 0);
    assert!(
        sc.replay
            .first_invalidation
            .as_ref()
            .expect("first invalidation")
            .cause
            .starts_with("crossed_book(")
    );
}

#[test]
fn cli_demo_help_succeeds_with_usage_and_modes() {
    for flag in ["--help", "-h"] {
        let out = Command::new(bookguard_bin())
            .args(["demo", flag])
            .output()
            .expect("run bookguard demo --help");
        assert_eq!(out.status.code(), Some(0));
        let stdout = String::from_utf8(out.stdout).expect("valid utf-8 stdout");
        assert!(stdout.contains("Usage:"));
        assert!(stdout.contains("dropped-delta"));
        assert!(stdout.contains("torn-journal"));
        assert!(out.stderr.is_empty());
    }
}

#[test]
fn cli_demo_rejects_invalid_missing_and_duplicate_options_with_clear_stderr() {
    let cases: &[(&[&str], &str)] = &[
        (&["demo", "--mode", "bogus-fault"], "unknown fault mode"),
        (&["demo", "--mode"], "--mode requires a value"),
        (
            &["demo", "--mode", "bogus", "--mode", "all"],
            "duplicate --mode",
        ),
        (&["demo", "--seed", "not-a-number"], "invalid --seed value"),
        (&["demo", "--seed"], "--seed requires a u64 value"),
        (&["demo", "--seed", "1", "--seed", "2"], "duplicate --seed"),
        (&["demo", "--symbol", "bad symbol"], "invalid symbol"),
        (&["demo", "--symbol"], "--symbol requires a value"),
        (
            &["demo", "--symbol", "BTC/USD", "--symbol", "ETH/USD"],
            "duplicate --symbol",
        ),
        (&["demo", "--unknown-flag"], "unrecognized argument"),
    ];

    for (args, expected_stderr) in cases {
        let out = Command::new(bookguard_bin())
            .args(*args)
            .output()
            .expect("run invalid demo invocation");
        assert_eq!(
            out.status.code(),
            Some(1),
            "expected exit code 1 for args {args:?}"
        );
        let stderr = String::from_utf8(out.stderr).expect("valid utf-8 stderr");
        assert!(
            stderr.to_ascii_lowercase().contains(expected_stderr),
            "expected stderr containing {expected_stderr:?} for {args:?}, got: {stderr:?}"
        );
    }
}
