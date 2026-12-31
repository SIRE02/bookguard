#![forbid(unsafe_code)]

use std::fs::{self, OpenOptions};
use std::path::PathBuf;
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};

use bookguard_core::{
    JournalWriter, ReplayReport, SessionManifest, Symbol, SyncMode, load_jsonl_records,
};

static NEXT_CLI_TEST_ID: AtomicU64 = AtomicU64::new(0);

fn temp_dir(label: &str) -> PathBuf {
    let id = NEXT_CLI_TEST_ID.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!(
        "bookguard_cli_replay_{}_{}_{}",
        std::process::id(),
        label,
        id
    ));
    fs::create_dir_all(&dir).expect("create temp test dir");
    dir
}

fn fixture_session_path() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .join("fixtures")
        .join("synthetic_session.jsonl")
}

#[test]
fn cli_replays_synthetic_session_twice_bit_identically_with_zero_non_live_quotes() {
    let bin = env!("CARGO_BIN_EXE_bookguard");
    let fixture = fixture_session_path();

    let run1 = Command::new(bin)
        .args(["replay", fixture.to_str().unwrap(), "--json"])
        .output()
        .expect("run 1 failed");
    assert!(
        run1.status.success(),
        "replay run 1 failed: {}",
        String::from_utf8_lossy(&run1.stderr)
    );

    let run2 = Command::new(bin)
        .args(["replay", fixture.to_str().unwrap(), "--json"])
        .output()
        .expect("run 2 failed");
    assert!(
        run2.status.success(),
        "replay run 2 failed: {}",
        String::from_utf8_lossy(&run2.stderr)
    );

    // Byte-for-byte identical deterministic output across repeated replays.
    assert_eq!(run1.stdout, run2.stdout);

    let report: ReplayReport =
        serde_json::from_slice(&run1.stdout).expect("stdout must be valid ReplayReport JSON");
    assert_eq!(report.final_state, "Live");
    assert_eq!(report.stats.events_processed, 10);
    assert_eq!(report.stats.snapshots_applied, 3);
    assert_eq!(report.stats.deltas_applied, 1);
    assert_eq!(report.stats.quotes_emitted, 4);
    assert_eq!(report.stats.quotes_suppressed, 2);
    assert_eq!(report.stats.non_live_quotes_emitted, 0);
    assert_eq!(report.stats.invalidations, 2);
    assert_eq!(report.stats.checksum_mismatches, 1);
    assert_eq!(report.stats.stale_events, 1);
    assert_eq!(report.stats.resyncs_completed, 2);

    // Assert exact first divergence sequence & CRC32 mismatch cause (seq=3 is the deliberate
    // corrupted delta on line 4; seq=4 is the suppressed delta while Invalidated).
    let first_inv = report
        .first_invalidation
        .as_ref()
        .expect("first_invalidation must be recorded");
    assert_eq!(first_inv.seq, 3);
    assert_eq!(first_inv.from, "Live");
    assert_eq!(
        first_inv.cause,
        "checksum_mismatch(expected=2207713834, actual=1558306155)"
    );
}

#[test]
fn cli_journal_manifest_verify_torn_tail_recovery_and_tamper_rejection() {
    let bin = env!("CARGO_BIN_EXE_bookguard");
    let dir = temp_dir("end_to_end");
    let jpath = dir.join("capture.bgj");
    let mpath = dir.join("capture.manifest.json");

    // Materialize binary journal + SHA-256 manifest from the synthetic fixture.
    let records = load_jsonl_records(fixture_session_path()).expect("load synthetic jsonl");
    let mut writer = JournalWriter::create_new(&jpath, SyncMode::AlwaysFsync).unwrap();
    for rec in &records {
        writer.append_record(rec).unwrap();
    }
    drop(writer);

    let manifest =
        SessionManifest::from_journal(&jpath, &Symbol::parse("BTC/USD").unwrap(), Some(10))
            .unwrap();
    manifest.write_to(&mpath).unwrap();

    // 1. verify-manifest succeeds on clean journal.
    let verify_ok = Command::new(bin)
        .args([
            "verify-manifest",
            mpath.to_str().unwrap(),
            jpath.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(
        verify_ok.status.success(),
        "verify-manifest failed: {}",
        String::from_utf8_lossy(&verify_ok.stderr)
    );

    // 2. Binary journal replay with --manifest produces FULL identical ReplayReport to JSONL replay.
    let jsonl_out = Command::new(bin)
        .args(["replay", fixture_session_path().to_str().unwrap(), "--json"])
        .output()
        .unwrap();
    let journal_out = Command::new(bin)
        .args([
            "replay",
            jpath.to_str().unwrap(),
            "--manifest",
            mpath.to_str().unwrap(),
            "--json",
        ])
        .output()
        .unwrap();
    assert!(
        journal_out.status.success(),
        "journal replay failed: {}",
        String::from_utf8_lossy(&journal_out.stderr)
    );
    let r_jsonl: ReplayReport = serde_json::from_slice(&jsonl_out.stdout).unwrap();
    let r_journal: ReplayReport = serde_json::from_slice(&journal_out.stdout).unwrap();
    assert_eq!(r_jsonl, r_journal);

    // 3. Conflicting CLI --symbol or --depth override against --manifest MUST fail loudly.
    let bad_sym_override = Command::new(bin)
        .args([
            "replay",
            jpath.to_str().unwrap(),
            "--manifest",
            mpath.to_str().unwrap(),
            "--symbol",
            "ETH/USD",
        ])
        .output()
        .unwrap();
    assert!(!bad_sym_override.status.success());

    let bad_depth_override = Command::new(bin)
        .args([
            "replay",
            jpath.to_str().unwrap(),
            "--manifest",
            mpath.to_str().unwrap(),
            "--depth",
            "5",
        ])
        .output()
        .unwrap();
    assert!(!bad_depth_override.status.success());

    // 4. Truncate final frame mid-write -> replay & verify-manifest MUST fail, recover fixes it.
    let orig_len = fs::metadata(&jpath).unwrap().len();
    {
        let f = OpenOptions::new().write(true).open(&jpath).unwrap();
        f.set_len(orig_len - 12).unwrap();
    }

    let fail_replay = Command::new(bin)
        .args(["replay", jpath.to_str().unwrap()])
        .output()
        .unwrap();
    assert!(!fail_replay.status.success());

    let fail_manifest = Command::new(bin)
        .args([
            "verify-manifest",
            mpath.to_str().unwrap(),
            jpath.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(!fail_manifest.status.success());

    let recover = Command::new(bin)
        .args(["recover", jpath.to_str().unwrap(), "--json"])
        .output()
        .unwrap();
    assert!(
        recover.status.success(),
        "recover failed: {}",
        String::from_utf8_lossy(&recover.stderr)
    );
    let rec_json: serde_json::Value = serde_json::from_slice(&recover.stdout).unwrap();
    assert_eq!(
        rec_json["valid_frames"].as_u64(),
        Some((records.len() - 1) as u64)
    );
    assert!(rec_json["truncated_bytes"].as_u64().unwrap() > 0);
    let qpath = PathBuf::from(rec_json["quarantine_path"].as_str().unwrap());
    assert!(qpath.exists());

    // 5. Recovered journal replays cleanly without errors.
    let post_recover_replay = Command::new(bin)
        .args(["replay", jpath.to_str().unwrap(), "--json"])
        .output()
        .unwrap();
    assert!(
        post_recover_replay.status.success(),
        "post-recover replay failed: {}",
        String::from_utf8_lossy(&post_recover_replay.stderr)
    );
    let post_report: ReplayReport = serde_json::from_slice(&post_recover_replay.stdout).unwrap();
    assert_eq!(post_report.stats.non_live_quotes_emitted, 0);

    let _ = fs::remove_dir_all(&dir);
}
