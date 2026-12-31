#![forbid(unsafe_code)]

//! Pure synchronous, deterministic core engine for BookGuard.
//!
//! All book state, checksum verification, health state transitions, crash-safe
//! journaling, replay, and fault injection live in this crate with zero async
//! runtime or network dependencies.

pub mod bench_harness;
pub mod book;
pub mod checksum;
pub mod decimal;
pub mod error;
pub mod fast_book;
pub mod fault;
pub mod journal;
pub mod kraken;
pub mod replay;
pub mod state;
pub mod time;

pub use bench_harness::{
    BenchConfig, BenchError, BenchReport, DEFAULT_BENCH_MESSAGES, DEFAULT_BENCH_ROUNDS,
    DEFAULT_BENCH_SEED, DEFAULT_BENCH_WARMUP, PathMetrics, StructuralMemoryMetrics,
    generate_kraken_wire_corpus, run_hot_path_benchmark,
};
pub use book::{Level, OrderBook, Price, Quantity, Side, Symbol};
pub use checksum::{
    ChecksumMismatch, KRAKEN_CHECKSUM_DEPTH, format_decimal_digits, kraken_checksum_payload,
    kraken_crc32, verify_kraken_crc32,
};
pub use decimal::Decimal;
pub use error::BookError;
pub use fast_book::CompactOrderBook;
pub use fault::{
    DEFAULT_FAULT_DEPTH, DEFAULT_FAULT_SEED, DEFAULT_FAULT_STALENESS_MS, FaultError, FaultMode,
    FaultScenarioReport, FaultSpec, FaultSuiteReport, JournalRecoverySummary, build_fault_events,
    generate_clean_events, run_all_fault_scenarios, run_fault_scenario, run_fault_suite,
};
pub use journal::{
    FrameReceipt, JournalError, JournalFrame, JournalRecord, JournalScan, JournalWriter,
    RecoveryReport, SessionManifest, SyncMode, TornTailInfo, TornTailReason, WireLevel,
    frame_crc32, read_journal_strict, recover_journal, scan_journal, scan_journal_bytes,
    sha256_bytes_hex, sha256_file_hex,
};
pub use kraken::{
    KRAKEN_SUPPORTED_DEPTHS, KRAKEN_WS_V2_URL, KrakenBookHeader, KrakenBookMessage,
    KrakenBookPayload, KrakenWireError, kraken_subscribe_request, kraken_subscribe_request_with_id,
    kraken_unsubscribe_request, kraken_unsubscribe_request_with_id, parse_kraken_v2_typed,
    parse_kraken_v2_typed_into, parse_kraken_v2_value, parse_rfc3339_utc_ns, validate_kraken_depth,
};
pub use replay::{
    ReplayError, ReplayQuoteSummary, ReplayReport, ReplayStats, ReplayTransition,
    load_jsonl_records, replay_events, replay_journal, replay_jsonl, replay_path,
};
pub use state::{
    BookEngine, EngineConfig, EngineEvent, EngineStats, HealthState, InvalidationReason, Quote,
    StateTransition, StepOutcome,
};
pub use time::{EventTimestamps, ExchangeTimeNs, ReceiptTimeNs};

/// Workspace package version inherited across internal BookGuard crates.
pub const VERSION: &str = env!("CARGO_PKG_VERSION");

/// Returns the BookGuard core workspace version string.
#[must_use]
pub const fn version() -> &'static str {
    VERSION
}

/// Source-revision metadata embedded at build time so untagged dev builds
/// never masquerade as releases.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BuildInfo {
    pub version: &'static str,
    pub git_sha: &'static str,
    pub git_dirty: Option<bool>,
}

impl BuildInfo {
    /// Formats a human-readable version line for CLI `--version` output.
    #[must_use]
    pub fn format_version_line(&self) -> String {
        let dirty_label = match self.git_dirty {
            Some(true) => "dirty",
            Some(false) => "clean",
            None => "unknown",
        };
        format!(
            "bookguard {} ({}, {})",
            self.version, self.git_sha, dirty_label
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn workspace_version_matches_cargo_pkg_version() {
        assert_eq!(version(), env!("CARGO_PKG_VERSION"));
        assert!(!version().is_empty());
    }

    #[test]
    fn build_info_formats_clean_dirty_and_unknown_states() {
        let clean = BuildInfo {
            version: "0.1.0-dev",
            git_sha: "e1085b6323cd",
            git_dirty: Some(false),
        };
        assert_eq!(
            clean.format_version_line(),
            "bookguard 0.1.0-dev (e1085b6323cd, clean)"
        );

        let dirty = BuildInfo {
            version: "0.1.0-dev",
            git_sha: "e1085b6323cd",
            git_dirty: Some(true),
        };
        assert_eq!(
            dirty.format_version_line(),
            "bookguard 0.1.0-dev (e1085b6323cd, dirty)"
        );

        let unknown = BuildInfo {
            version: "0.1.0-dev",
            git_sha: "unknown",
            git_dirty: None,
        };
        assert_eq!(
            unknown.format_version_line(),
            "bookguard 0.1.0-dev (unknown, unknown)"
        );
    }
}
