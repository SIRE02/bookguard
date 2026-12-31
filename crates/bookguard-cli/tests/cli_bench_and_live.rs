#![forbid(unsafe_code)]

use std::fs;
use std::io;
use std::path::PathBuf;
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};

use bookguard_core::{
    BenchReport, EngineEvent, EventTimestamps, ExchangeTimeNs, JournalWriter, Level, OrderBook,
    ReceiptTimeNs, ReplayReport, SessionManifest, Symbol, SyncMode, kraken_crc32,
};

static CLI_TMP_SEQ: AtomicU64 = AtomicU64::new(0);

struct TempDirGuard {
    path: PathBuf,
}

impl TempDirGuard {
    fn new(tag: &str) -> Self {
        let pid = std::process::id();
        let base = std::env::temp_dir();
        for _ in 0..1_024 {
            let seq = CLI_TMP_SEQ.fetch_add(1, Ordering::Relaxed);
            let path = base.join(format!("bookguard_cli_{tag}_{pid}_{seq}"));
            match fs::create_dir(&path) {
                Ok(()) => return Self { path },
                Err(err) if err.kind() == io::ErrorKind::AlreadyExists => continue,
                Err(err) => panic!("failed to create temp dir: {err}"),
            }
        }
        panic!("unable to allocate unique temp dir");
    }
}

impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

fn bookguard_bin() -> &'static str {
    env!("CARGO_BIN_EXE_bookguard")
}

#[test]
fn cli_bench_runs_offline_verifies_parity_and_emits_valid_json() {
    let out = Command::new(bookguard_bin())
        .args([
            "bench",
            "--messages",
            "200",
            "--warmup",
            "20",
            "--rounds",
            "3",
            "--seed",
            "77",
            "--json",
        ])
        .output()
        .expect("run bookguard bench --json");

    assert_eq!(
        out.status.code(),
        Some(0),
        "bookguard bench failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );

    let report: BenchReport = serde_json::from_slice(&out.stdout).expect("valid BenchReport JSON");
    assert_eq!(report.symbol, "BTC/USD");
    assert_eq!(report.depth, 10);
    assert_eq!(report.messages_per_round, 200);
    assert_eq!(report.rounds, 3);
    assert_eq!(report.seed, 77);
    assert!(report.parity_verified);
    assert_eq!(report.baseline.crc_verifications, 200);
    assert_eq!(report.optimized.crc_verifications, 200);
    assert_eq!(report.baseline.crc_failures, 0);
    assert_eq!(report.optimized.crc_failures, 0);
    assert!(report.baseline.throughput_msgs_per_sec > 0.0);
    assert!(report.optimized.throughput_msgs_per_sec > 0.0);
    assert!(report.full_frame_parity_verified);
    assert_eq!(report.baseline.latency_samples, 400);
}

#[test]
fn cli_replay_inherits_manifest_staleness_and_allows_explicit_override() {
    let sym = Symbol::parse("BTC/USD").unwrap();
    let mut book = OrderBook::new(sym.clone(), Some(10)).unwrap();
    let snap_bids = [Level::parse("95000.10", "1.00000000").unwrap()];
    let snap_asks = [Level::parse("95000.20", "1.00000000").unwrap()];
    book.apply_snapshot(snap_bids, snap_asks).unwrap();
    let snap_crc = kraken_crc32(&book);

    book.apply_delta(
        [Level::parse("95000.10", "2.00000000").unwrap()],
        std::iter::empty(),
    );
    let delta_crc = kraken_crc32(&book);

    let tmp = TempDirGuard::new("manifest_stale");
    let jpath = tmp.path.join("session.bgj");
    let mpath = tmp.path.join("session.manifest.json");

    {
        let mut w = JournalWriter::create_new(&jpath, SyncMode::AlwaysFsync).unwrap();
        w.append_event(&EngineEvent::Connect {
            at: ReceiptTimeNs::new(1_000_000_000),
        })
        .unwrap();
        w.append_event(&EngineEvent::Snapshot {
            symbol: sym.clone(),
            timestamps: EventTimestamps::new(
                ExchangeTimeNs::new(1_000_000_000),
                ReceiptTimeNs::new(1_000_000_000),
            ),
            bids: snap_bids.to_vec(),
            asks: snap_asks.to_vec(),
            checksum: snap_crc,
        })
        .unwrap();
        // 6-second gap: healthy under 10s live manifest threshold, stale under 5s default!
        w.append_event(&EngineEvent::Delta {
            symbol: sym.clone(),
            timestamps: EventTimestamps::new(
                ExchangeTimeNs::new(7_000_000_000),
                ReceiptTimeNs::new(7_000_000_000),
            ),
            bids: vec![Level::parse("95000.10", "2.00000000").unwrap()],
            asks: Vec::new(),
            checksum: delta_crc,
        })
        .unwrap();
    }

    let manifest = SessionManifest::from_journal(&jpath, &sym, Some(10))
        .unwrap()
        .with_max_staleness_ms(10_000);
    manifest.write_to(&mpath).unwrap();

    // Without `--stale-ms`, replay MUST inherit `10_000` from the manifest and remain `Live`.
    let inherited = Command::new(bookguard_bin())
        .args([
            "replay",
            jpath.to_str().unwrap(),
            "--manifest",
            mpath.to_str().unwrap(),
            "--json",
        ])
        .output()
        .expect("run inherited replay");
    assert_eq!(inherited.status.code(), Some(0));
    let inherited_rep: ReplayReport = serde_json::from_slice(&inherited.stdout).unwrap();
    assert_eq!(inherited_rep.max_staleness_ms, 10_000);
    assert_eq!(inherited_rep.final_state, "Live");
    assert_eq!(inherited_rep.stats.stale_events, 0);

    // Explicit `--stale-ms 5000` MUST override the manifest and detect the 6-second gap as stale.
    let overridden = Command::new(bookguard_bin())
        .args([
            "replay",
            jpath.to_str().unwrap(),
            "--manifest",
            mpath.to_str().unwrap(),
            "--stale-ms",
            "5000",
            "--json",
        ])
        .output()
        .expect("run overridden replay");
    assert_eq!(overridden.status.code(), Some(0));
    let overridden_rep: ReplayReport = serde_json::from_slice(&overridden.stdout).unwrap();
    assert_eq!(overridden_rep.max_staleness_ms, 5_000);
    assert_eq!(overridden_rep.stats.stale_events, 1);
    assert!(
        overridden_rep
            .final_state
            .starts_with("Invalidated(stale_feed(")
    );
}

#[test]
fn cli_bench_and_live_help_and_validation_work_offline() {
    for sub in ["bench", "live"] {
        let out = Command::new(bookguard_bin())
            .args([sub, "--help"])
            .output()
            .expect("run help");
        assert_eq!(out.status.code(), Some(0));
        let stdout = String::from_utf8(out.stdout).expect("utf-8");
        assert!(stdout.contains("Usage:"));
    }

    let invalid_cases: &[(&[&str], &str)] = &[
        (&["bench", "--depth", "0"], "max_depth"),
        (&["bench", "--messages", "0"], "messages must be >= 1"),
        (
            &["bench", "--rounds", "1", "--rounds", "2"],
            "duplicate --rounds",
        ),
        (
            &["live", "--depth", "15"],
            "unsupported kraken ws v2 book depth",
        ),
        (
            &["live", "--manifest", "m.json"],
            "capture_manifest requires capture_journal",
        ),
        (
            &["live", "--symbol", "BTC/USD", "--symbol", "ETH/USD"],
            "duplicate --symbol",
        ),
    ];

    for (args, expected) in invalid_cases {
        let out = Command::new(bookguard_bin())
            .args(*args)
            .output()
            .expect("run invalid cli case");
        assert_eq!(out.status.code(), Some(1), "expected failure for {args:?}");
        let stderr = String::from_utf8(out.stderr).expect("utf-8");
        assert!(
            stderr.to_ascii_lowercase().contains(expected),
            "expected stderr containing {expected:?} for {args:?}, got: {stderr:?}"
        );
    }
}
