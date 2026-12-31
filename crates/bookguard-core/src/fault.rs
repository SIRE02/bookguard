use std::error::Error;
use std::fmt;
use std::fs::{self, OpenOptions};
use std::io;
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::VERSION;
use crate::book::{Level, OrderBook, Price, Quantity, Symbol};
use crate::checksum::kraken_crc32;
use crate::decimal::Decimal;
use crate::error::BookError;
use crate::journal::{
    FRAME_HEADER_LEN, JournalError, JournalWriter, SessionManifest, SyncMode, read_journal_strict,
    recover_journal, sha256_bytes_hex,
};
use crate::replay::{ReplayError, ReplayReport, replay_events, replay_journal};
use crate::state::{EngineConfig, EngineEvent};
use crate::time::{EventTimestamps, ExchangeTimeNs, ReceiptTimeNs};

/// Default deterministic seed for [`FaultSuiteReport`] and `bookguard demo`.
pub const DEFAULT_FAULT_SEED: u64 = 2026_0319;

/// Default maximum staleness threshold used by fault scenarios (5 seconds).
pub const DEFAULT_FAULT_STALENESS_MS: u64 = 5_000;

/// Default bounded L2 depth used by fault scenarios (Kraken top-10 checksum depth).
pub const DEFAULT_FAULT_DEPTH: usize = 10;

/// Default normal inter-delta cadence (250 ms), scaled down automatically when
/// `max_staleness` is smaller so ordinary live deltas never trip staleness guards.
const DEFAULT_STEP_NS: u64 = 250_000_000;

/// Maximum attempts to regenerate a delta quantity if a 1-in-2^32 CRC32 collision occurs.
const MAX_CRC_COLLISION_RETRIES: u128 = 64;

/// Maximum directory-creation attempts when allocating an exclusive temp directory.
const MAX_TEMP_DIR_ATTEMPTS: usize = 1_024;

static TEMP_DIR_COUNTER: AtomicU64 = AtomicU64::new(0);

/// Deterministic 6-mode failure taxonomy exercised by BookGuard's offline fault injector.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum FaultMode {
    /// Drops an interior live delta frame, forcing Kraken CRC32 divergence on the next delta.
    DroppedDelta,
    /// Swaps two adjacent deltas while preserving monotonic local receipt slots.
    ReorderedDelta,
    /// Corrupts a live delta's wire quantity while keeping the original wire CRC32 checksum.
    CorruptedChecksum,
    /// Injects a bid `>=` best ask with a recomputed valid Kraken CRC32 to exercise the crossed-book guard directly.
    CrossedBook,
    /// Injects a deterministic `Tick` exceeding `max_staleness` to exercise feed-staleness invalidation.
    StaleFeed,
    /// Truncates the trailing frame of a persisted `.bgj` journal mid-write and verifies quarantine-before-truncate recovery.
    TornJournal,
}

impl FaultMode {
    /// Canonical ordered list of all six supported fault modes.
    pub const ALL: [Self; 6] = [
        Self::DroppedDelta,
        Self::ReorderedDelta,
        Self::CorruptedChecksum,
        Self::CrossedBook,
        Self::StaleFeed,
        Self::TornJournal,
    ];

    /// Stable CLI/JSON kebab-case identifier.
    #[must_use]
    pub const fn slug(self) -> &'static str {
        match self {
            Self::DroppedDelta => "dropped-delta",
            Self::ReorderedDelta => "reordered-delta",
            Self::CorruptedChecksum => "corrupted-checksum",
            Self::CrossedBook => "crossed-book",
            Self::StaleFeed => "stale-feed",
            Self::TornJournal => "torn-journal",
        }
    }

    /// Short human-readable title.
    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::DroppedDelta => "Dropped Delta",
            Self::ReorderedDelta => "Reordered Delta",
            Self::CorruptedChecksum => "Corrupted Checksum",
            Self::CrossedBook => "Crossed Book (Valid CRC32)",
            Self::StaleFeed => "Stale Feed Gap",
            Self::TornJournal => "Mid-Write Journal Truncation",
        }
    }

    /// Concise explanation of what the fault injects.
    #[must_use]
    pub const fn description(self) -> &'static str {
        match self {
            Self::DroppedDelta => {
                "Drops an interior live delta frame so the successor delta's Kraken CRC32 diverges."
            }
            Self::ReorderedDelta => {
                "Swaps two adjacent deltas across monotonic receipt slots so book state diverges before resync."
            }
            Self::CorruptedChecksum => {
                "Corrupts a wire level quantity without updating the wire CRC32 checksum."
            }
            Self::CrossedBook => {
                "Injects a bid above best ask with a recomputed valid CRC32 to prove the crossed-book guard fires independently."
            }
            Self::StaleFeed => {
                "Advances deterministic clock past max_staleness without updates to trigger stale-feed invalidation."
            }
            Self::TornJournal => {
                "Truncates a persisted binary journal mid-frame, quarantines the torn tail, and replays the recovered log."
            }
        }
    }

    /// Canonical failure mechanism that must be observed for this mode.
    #[must_use]
    pub const fn expected_detection(self) -> &'static str {
        match self {
            Self::DroppedDelta | Self::ReorderedDelta | Self::CorruptedChecksum => {
                "checksum_mismatch"
            }
            Self::CrossedBook => "crossed_book",
            Self::StaleFeed => "stale_feed",
            Self::TornJournal => "torn_tail_quarantined",
        }
    }

    /// Parses a CLI or config fault-mode slug (accepts kebab-case or snake_case).
    pub fn parse(input: &str) -> Result<Self, FaultError> {
        let normalized = input.trim().to_ascii_lowercase().replace('_', "-");
        match normalized.as_str() {
            "dropped-delta" => Ok(Self::DroppedDelta),
            "reordered-delta" => Ok(Self::ReorderedDelta),
            "corrupted-checksum" => Ok(Self::CorruptedChecksum),
            "crossed-book" => Ok(Self::CrossedBook),
            "stale-feed" => Ok(Self::StaleFeed),
            "torn-journal" => Ok(Self::TornJournal),
            _ => Err(FaultError::UnknownMode {
                input: input.to_owned(),
            }),
        }
    }
}

impl FromStr for FaultMode {
    type Err = FaultError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::parse(s)
    }
}

impl fmt::Display for FaultMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.slug())
    }
}

/// Errors produced when configuring or running a deterministic fault scenario.
#[derive(Debug)]
pub enum FaultError {
    UnknownMode { input: String },
    InvalidConfiguration { detail: String },
    Book(BookError),
    Journal(JournalError),
    Replay(ReplayError),
    Io(io::Error),
    InvariantViolation { mode: FaultMode, detail: String },
}

impl fmt::Display for FaultError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnknownMode { input } => write!(
                f,
                "unknown fault mode {input:?} (expected one of: dropped-delta, reordered-delta, corrupted-checksum, crossed-book, stale-feed, torn-journal)"
            ),
            Self::InvalidConfiguration { detail } => {
                write!(f, "invalid fault scenario configuration: {detail}")
            }
            Self::Book(err) => write!(f, "fault injector book error: {err}"),
            Self::Journal(err) => write!(f, "fault injector journal error: {err}"),
            Self::Replay(err) => write!(f, "fault injector replay error: {err}"),
            Self::Io(err) => write!(f, "fault injector I/O error: {err}"),
            Self::InvariantViolation { mode, detail } => {
                write!(f, "fault injector invariant violation ({mode}): {detail}")
            }
        }
    }
}

impl Error for FaultError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::UnknownMode { .. }
            | Self::InvalidConfiguration { .. }
            | Self::InvariantViolation { .. } => None,
            Self::Book(err) => Some(err),
            Self::Journal(err) => Some(err),
            Self::Replay(err) => Some(err),
            Self::Io(err) => Some(err),
        }
    }
}

impl From<BookError> for FaultError {
    fn from(err: BookError) -> Self {
        Self::Book(err)
    }
}

impl From<JournalError> for FaultError {
    fn from(err: JournalError) -> Self {
        Self::Journal(err)
    }
}

impl From<ReplayError> for FaultError {
    fn from(err: ReplayError) -> Self {
        Self::Replay(err)
    }
}

impl From<io::Error> for FaultError {
    fn from(err: io::Error) -> Self {
        Self::Io(err)
    }
}

/// Deterministic specification for one fault-injection scenario.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FaultSpec {
    pub mode: FaultMode,
    pub seed: u64,
    pub symbol: Symbol,
    pub max_depth: Option<usize>,
    pub max_staleness: Duration,
}

impl FaultSpec {
    /// Creates a [`FaultSpec`] using default BookGuard depth (10) and staleness (5s).
    #[must_use]
    pub fn new(mode: FaultMode, seed: u64, symbol: Symbol) -> Self {
        Self {
            mode,
            seed,
            symbol,
            max_depth: Some(DEFAULT_FAULT_DEPTH),
            max_staleness: Duration::from_millis(DEFAULT_FAULT_STALENESS_MS),
        }
    }

    /// Returns the matching [`EngineConfig`] for this scenario.
    #[must_use]
    pub fn engine_config(&self) -> EngineConfig {
        EngineConfig::new(self.symbol.clone(), self.max_depth, self.max_staleness)
    }
}

/// Deterministic persistence-recovery metrics reported for [`FaultMode::TornJournal`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JournalRecoverySummary {
    pub committed_frames_before_crash: u64,
    pub committed_bytes_before_crash: u64,
    pub truncated_bytes: u64,
    pub quarantined_bytes: u64,
    pub quarantine_exact_match: bool,
    pub committed_prefix_exact_match: bool,
    pub strict_read_rejected: bool,
    pub tail_reason: String,
    pub recovered_frames: u64,
    pub recovered_bytes: u64,
    pub manifest_verified: bool,
}

/// Deterministic verification report for one executed fault scenario.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FaultScenarioReport {
    pub mode: FaultMode,
    pub mode_label: String,
    pub description: String,
    pub seed: u64,
    pub symbol: String,
    pub expected_detection: String,
    pub detected: bool,
    pub recovered: bool,
    pub double_replay_identical: bool,
    pub passed: bool,
    pub journal_recovery: Option<JournalRecoverySummary>,
    pub replay: ReplayReport,
}

/// Aggregated deterministic verification report across one or more fault scenarios.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FaultSuiteReport {
    pub engine_version: String,
    pub seed: u64,
    pub symbol: String,
    pub scenarios_run: usize,
    pub faults_detected: usize,
    pub faults_recovered: usize,
    pub total_non_live_leaks: u64,
    pub all_deterministic: bool,
    pub all_passed: bool,
    pub scenarios: Vec<FaultScenarioReport>,
}

impl FaultSuiteReport {
    /// Formats a concise, engineer-readable offline demo report.
    #[must_use]
    pub fn format_text(&self) -> String {
        let mut lines = Vec::new();
        lines.push(format!(
            "BookGuard Offline Fault-Injection Demo ({} | symbol={} | seed={})",
            self.engine_version, self.symbol, self.seed
        ));
        lines.push("=".repeat(78));

        for (idx, sc) in self.scenarios.iter().enumerate() {
            let status = if sc.passed { "PASS" } else { "FAIL" };
            lines.push(format!(
                "[{}/{}] {} ({}) — {}",
                idx + 1,
                self.scenarios_run,
                sc.mode_label,
                sc.mode.slug(),
                status
            ));
            lines.push(format!("  Fault:       {}", sc.description));

            if let Some(ref jr) = sc.journal_recovery {
                lines.push(format!(
                    "  Crash cut:   truncated={}B quarantined={}B (exact_match={}, strict_rejected={}) reason={}",
                    jr.truncated_bytes,
                    jr.quarantined_bytes,
                    jr.quarantine_exact_match,
                    jr.strict_read_rejected,
                    jr.tail_reason
                ));
                lines.push(format!(
                    "  Recovery:    {}/{} committed frames intact ({}B, prefix_exact={}), manifest_verified={}, final_state={}",
                    jr.recovered_frames,
                    jr.committed_frames_before_crash,
                    jr.recovered_bytes,
                    jr.committed_prefix_exact_match,
                    jr.manifest_verified,
                    sc.replay.final_state
                ));
            } else if let Some(ref inv) = sc.replay.first_invalidation {
                lines.push(format!(
                    "  Divergence:  seq={} at={}ns ({} -> {}) cause={}",
                    inv.seq, inv.at_ns, inv.from, inv.to, inv.cause
                ));
                lines.push(format!(
                    "  Recovery:    resyncs={} final_state={}",
                    sc.replay.stats.resyncs_completed, sc.replay.final_state
                ));
            } else {
                lines.push("  Divergence:  none".to_owned());
            }

            lines.push(format!(
                "  Quotes:      emitted={} suppressed={} non_live_leaks={}",
                sc.replay.stats.quotes_emitted,
                sc.replay.stats.quotes_suppressed,
                sc.replay.stats.non_live_quotes_emitted
            ));
            lines.push(format!(
                "  Determinism: double_replay_identical={} trace_sha256={}",
                sc.double_replay_identical, sc.replay.trace_sha256
            ));
        }

        lines.push("=".repeat(78));
        lines.push(format!(
            "Summary: {}/{} detected | {}/{} recovered | non_live_leaks={} | deterministic={} | verdict={}",
            self.faults_detected,
            self.scenarios_run,
            self.faults_recovered,
            self.scenarios_run,
            self.total_non_live_leaks,
            self.all_deterministic,
            if self.all_passed { "PASS" } else { "FAIL" }
        ));
        lines.join("\n")
    }
}

/// Pure-Rust deterministic SplitMix64 PRNG (zero external RNG dependencies, identical
/// across all platforms and Rust releases).
#[derive(Debug, Clone)]
struct SplitMix64 {
    state: u64,
}

impl SplitMix64 {
    const fn new(seed: u64) -> Self {
        Self { state: seed }
    }

    fn next_u64(&mut self) -> u64 {
        self.state = self.state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.state;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn gen_range(&mut self, upper_exclusive: u64) -> u64 {
        debug_assert!(upper_exclusive > 0);
        self.next_u64() % upper_exclusive
    }
}

/// Exclusive RAII temporary workspace directory for [`FaultMode::TornJournal`] execution.
///
/// Uses atomic `fs::create_dir` with collision retries so it never attaches to or
/// removes a preexisting directory.
struct ScopedTempDir {
    path: PathBuf,
}

impl ScopedTempDir {
    fn new(prefix: &str, seed: u64) -> io::Result<Self> {
        let pid = std::process::id();
        let base = std::env::temp_dir();

        for _ in 0..MAX_TEMP_DIR_ATTEMPTS {
            let seq = TEMP_DIR_COUNTER.fetch_add(1, Ordering::Relaxed);
            let path = base.join(format!("{prefix}_{pid}_{seed:016x}_{seq}"));
            match fs::create_dir(&path) {
                Ok(()) => return Ok(Self { path }),
                Err(err) if err.kind() == io::ErrorKind::AlreadyExists => continue,
                Err(err) => return Err(err),
            }
        }

        Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            "failed to allocate unique temporary directory after retries",
        ))
    }

    fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for ScopedTempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

/// Deterministic clean synthetic session used as the ground-truth baseline before fault injection.
#[derive(Debug, Clone)]
struct CleanSession {
    connect: EngineEvent,
    snapshot: EngineEvent,
    deltas: Vec<EngineEvent>,
    /// Ground-truth book state immediately before each delta `deltas[i]`.
    book_before_delta: Vec<OrderBook>,
    /// Ground-truth book state immediately after all `deltas`.
    final_book: OrderBook,
    /// Last receipt timestamp used in `deltas`.
    last_receipt_ns: u64,
    /// Inter-event step cadence derived from `max_staleness`.
    step_ns: u64,
}

fn price_from_cents(cents: u128) -> Result<Price, BookError> {
    Price::new(Decimal::from_parts(cents, 2)?)
}

fn qty_from_micros(units_1e8: u128) -> Result<Quantity, BookError> {
    Ok(Quantity::new(Decimal::from_parts(units_1e8, 8)?))
}

fn checked_add_ns(base: u64, delta: u64, context: &str) -> Result<u64, FaultError> {
    base.checked_add(delta)
        .ok_or_else(|| FaultError::InvalidConfiguration {
            detail: format!("timestamp overflow while computing {context}"),
        })
}

/// Derives a safe inter-delta cadence from `max_staleness`:
/// - At the default 5s staleness, returns 250ms.
/// - For tighter thresholds (e.g. 300ms), returns `limit_ns / 4` (75ms) so even
///   a dropped delta's 2-step gap (`150ms`) stays strictly within `max_staleness`.
/// - For `Duration::ZERO`, returns `0` so equal monotonic timestamps keep ordinary
///   live deltas valid until the injected fault fires.
fn cadence_step_ns(max_staleness: Duration) -> u64 {
    let limit_ns = u64::try_from(max_staleness.as_nanos()).unwrap_or(u64::MAX);
    (limit_ns / 4).min(DEFAULT_STEP_NS)
}

fn build_clean_session(
    symbol: &Symbol,
    seed: u64,
    max_depth: Option<usize>,
    max_staleness: Duration,
    delta_count: usize,
    d2_qty_salt: u128,
) -> Result<CleanSession, FaultError> {
    if max_depth == Some(0) {
        return Err(BookError::InvalidDepth { depth: 0 }.into());
    }

    let mut rng = SplitMix64::new(seed ^ 0x51A7_2026_B006_CAFE);
    // Bound synthetic fixture depth to at most 10 levels (Kraken CRC32 window) and
    // never exceed a smaller configured `max_depth`, preventing both depth-truncation
    // discards and huge-depth price underflow.
    let fixture_depth = max_depth
        .unwrap_or(DEFAULT_FAULT_DEPTH)
        .min(DEFAULT_FAULT_DEPTH);
    let active_levels = fixture_depth.min(5);
    let step_ns = cadence_step_ns(max_staleness);
    let transit_ns = if step_ns == 0 {
        0
    } else {
        1_000_000u64.min(step_ns / 2)
    };

    // Base best bid in [90_000.00, 99_000.00] cents, best ask = best_bid + 0.20..=0.50.
    let base_bid_cents: u128 = 9_000_000 + u128::from(rng.gen_range(900_000));
    let spread_cents: u128 = 20 + u128::from(rng.gen_range(31));
    let base_ask_cents: u128 = base_bid_cents + spread_cents;

    let mut initial_bids = Vec::with_capacity(fixture_depth);
    let mut initial_asks = Vec::with_capacity(fixture_depth);
    for i in 0..fixture_depth {
        let offset = (i as u128) * 50; // $0.50 tick spacing
        let bid_cents =
            base_bid_cents
                .checked_sub(offset)
                .ok_or_else(|| FaultError::InvalidConfiguration {
                    detail: "synthetic bid ladder underflowed minimum price".to_owned(),
                })?;
        let ask_cents =
            base_ask_cents
                .checked_add(offset)
                .ok_or_else(|| FaultError::InvalidConfiguration {
                    detail: "synthetic ask ladder overflowed price".to_owned(),
                })?;
        let bid_price = price_from_cents(bid_cents)?;
        let ask_price = price_from_cents(ask_cents)?;
        let bid_qty = qty_from_micros(50_000_000 + u128::from(rng.gen_range(400_000_000)))?;
        let ask_qty = qty_from_micros(50_000_000 + u128::from(rng.gen_range(400_000_000)))?;
        initial_bids.push(Level::new(bid_price, bid_qty));
        initial_asks.push(Level::new(ask_price, ask_qty));
    }

    let mut book = OrderBook::new(symbol.clone(), max_depth)?;
    book.apply_snapshot(initial_bids.iter().copied(), initial_asks.iter().copied())?;
    let snap_crc = kraken_crc32(&book);

    let connect_ns: u64 = 1_000_000_000;
    let snap_exch_ns: u64 = 1_000_000_000;
    let snap_rcpt_ns: u64 = checked_add_ns(snap_exch_ns, transit_ns, "snapshot receipt")?;

    let connect = EngineEvent::Connect {
        at: ReceiptTimeNs::new(connect_ns),
    };
    let snapshot = EngineEvent::Snapshot {
        symbol: symbol.clone(),
        timestamps: EventTimestamps::new(
            ExchangeTimeNs::new(snap_exch_ns),
            ReceiptTimeNs::new(snap_rcpt_ns),
        ),
        bids: initial_bids.clone(),
        asks: initial_asks.clone(),
        checksum: snap_crc,
    };

    let mut deltas = Vec::with_capacity(delta_count);
    let mut book_before_delta = Vec::with_capacity(delta_count);
    let mut last_receipt_ns = snap_rcpt_ns;

    // Alternating sides (even index -> bid, odd index -> ask) inside the top
    // `min(effective_depth, 5)` visible levels with strictly distinct new quantities
    // guarantees every delta mutates Kraken's top-10 CRC32 input (even at depth 1)
    // and adjacent deltas modify disjoint book sides.
    for idx in 0..delta_count {
        book_before_delta.push(book.clone());
        let step_offset = (idx as u64 + 1).checked_mul(step_ns).ok_or_else(|| {
            FaultError::InvalidConfiguration {
                detail: "delta schedule overflow".to_owned(),
            }
        })?;
        let exch_ns = checked_add_ns(snap_exch_ns, step_offset, "delta exchange time")?;
        let rcpt_ns = checked_add_ns(exch_ns, transit_ns, "delta receipt time")?;
        last_receipt_ns = rcpt_ns;

        let level_idx = (idx / 2) % active_levels;
        let is_bid = idx % 2 == 0;
        let target_price = if is_bid {
            initial_bids[level_idx].price
        } else {
            initial_asks[level_idx].price
        };

        let existing_qty = if is_bid {
            book.bids()
                .find(|l| l.price == target_price)
                .map(|l| l.qty.as_decimal().mantissa())
                .unwrap_or(0)
        } else {
            book.asks()
                .find(|l| l.price == target_price)
                .map(|l| l.qty.as_decimal().mantissa())
                .unwrap_or(0)
        };

        let mut new_units = 25_000_000 + u128::from(rng.gen_range(500_000_000));
        if idx == 2 && d2_qty_salt > 0 {
            new_units = new_units.saturating_add(d2_qty_salt * 13_337);
        }
        if new_units == existing_qty {
            new_units += 10_000;
        }
        let level = Level::new(target_price, qty_from_micros(new_units)?);

        let (delta_bids, delta_asks) = if is_bid {
            (vec![level], Vec::new())
        } else {
            (Vec::new(), vec![level])
        };

        book.apply_delta(delta_bids.iter().copied(), delta_asks.iter().copied());
        let crc = kraken_crc32(&book);

        deltas.push(EngineEvent::Delta {
            symbol: symbol.clone(),
            timestamps: EventTimestamps::new(
                ExchangeTimeNs::new(exch_ns),
                ReceiptTimeNs::new(rcpt_ns),
            ),
            bids: delta_bids,
            asks: delta_asks,
            checksum: crc,
        });
    }

    Ok(CleanSession {
        connect,
        snapshot,
        deltas,
        book_before_delta,
        final_book: book,
        last_receipt_ns,
        step_ns,
    })
}

/// Builds a clean session whose `D2` vs `D3` interaction has zero accidental CRC32
/// collision when `D2` is dropped or reordered after `D3`, without ever mutating
/// the wire checksum during injection.
fn build_collision_free_session(spec: &FaultSpec) -> Result<CleanSession, FaultError> {
    for salt in 0..=MAX_CRC_COLLISION_RETRIES {
        let session = build_clean_session(
            &spec.symbol,
            spec.seed,
            spec.max_depth,
            spec.max_staleness,
            6,
            salt,
        )?;
        let EngineEvent::Delta {
            bids,
            asks,
            checksum,
            ..
        } = &session.deltas[3]
        else {
            unreachable!("delta list contains only deltas");
        };
        let mut probe = session.book_before_delta[2].clone();
        probe.apply_delta(bids.iter().copied(), asks.iter().copied());
        if kraken_crc32(&probe) != *checksum {
            return Ok(session);
        }
    }

    Err(FaultError::InvariantViolation {
        mode: spec.mode,
        detail: "unable to find collision-free delta sequence within retry bound".to_owned(),
    })
}

/// Appends a deterministic recovery sequence (`RequestResync`, fresh valid `Snapshot`,
/// and two post-recovery live `Delta`s) onto `events`.
fn append_recovery_tail(
    events: &mut Vec<EngineEvent>,
    symbol: &Symbol,
    base_book: &OrderBook,
    start_receipt_ns: u64,
    step_ns: u64,
    seed: u64,
) -> Result<(), FaultError> {
    let mut rng = SplitMix64::new(seed ^ 0x4EC0_0E47_1234_5678);
    let transit_ns = if step_ns == 0 {
        0
    } else {
        1_000_000u64.min(step_ns / 2)
    };
    let resync_gap = step_ns;
    let snap_gap = if step_ns == 0 {
        0
    } else {
        (step_ns * 4 / 5).max(1)
    };

    let resync_ns = checked_add_ns(start_receipt_ns, resync_gap, "recovery resync timestamp")?;
    events.push(EngineEvent::RequestResync {
        at: ReceiptTimeNs::new(resync_ns),
    });

    let mut recovered_book = base_book.clone();
    let snap_bids: Vec<Level> = recovered_book.bids().copied().collect();
    let snap_asks: Vec<Level> = recovered_book.asks().copied().collect();
    let snap_crc = kraken_crc32(&recovered_book);
    let snap_exch_ns = checked_add_ns(resync_ns, snap_gap, "recovery snapshot exchange time")?;
    let snap_rcpt_ns = checked_add_ns(snap_exch_ns, transit_ns, "recovery snapshot receipt time")?;

    events.push(EngineEvent::Snapshot {
        symbol: symbol.clone(),
        timestamps: EventTimestamps::new(
            ExchangeTimeNs::new(snap_exch_ns),
            ReceiptTimeNs::new(snap_rcpt_ns),
        ),
        bids: snap_bids.clone(),
        asks: snap_asks.clone(),
        checksum: snap_crc,
    });

    for step in 0..2u64 {
        let step_offset =
            (step + 1)
                .checked_mul(step_ns)
                .ok_or_else(|| FaultError::InvalidConfiguration {
                    detail: "recovery delta schedule overflow".to_owned(),
                })?;
        let exch_ns = checked_add_ns(snap_exch_ns, step_offset, "recovery delta exchange time")?;
        let rcpt_ns = checked_add_ns(exch_ns, transit_ns, "recovery delta receipt time")?;
        let is_bid = step % 2 == 0;
        let target_price = if is_bid {
            snap_bids[0].price
        } else {
            snap_asks[0].price
        };
        let qty = qty_from_micros(75_000_000 + u128::from(rng.gen_range(300_000_000)))?;
        let lvl = Level::new(target_price, qty);
        let (bids, asks) = if is_bid {
            (vec![lvl], Vec::new())
        } else {
            (Vec::new(), vec![lvl])
        };
        recovered_book.apply_delta(bids.iter().copied(), asks.iter().copied());
        let crc = kraken_crc32(&recovered_book);

        events.push(EngineEvent::Delta {
            symbol: symbol.clone(),
            timestamps: EventTimestamps::new(
                ExchangeTimeNs::new(exch_ns),
                ReceiptTimeNs::new(rcpt_ns),
            ),
            bids,
            asks,
            checksum: crc,
        });
    }

    Ok(())
}

/// Generates a deterministic clean synthetic event sequence with zero faults.
pub fn generate_clean_events(
    symbol: &Symbol,
    seed: u64,
    max_depth: Option<usize>,
    delta_count: usize,
) -> Result<Vec<EngineEvent>, BookError> {
    let session = build_clean_session(
        symbol,
        seed,
        max_depth,
        Duration::from_millis(DEFAULT_FAULT_STALENESS_MS),
        delta_count,
        0,
    )
    .map_err(|err| match err {
        FaultError::Book(book_err) => book_err,
        other => BookError::InvalidDecimal {
            input: other.to_string(),
        },
    })?;
    let mut events = Vec::with_capacity(2 + session.deltas.len());
    events.push(session.connect);
    events.push(session.snapshot);
    events.extend(session.deltas);
    Ok(events)
}

/// Builds the fault-injected event stream for stream-level fault modes
/// (`DroppedDelta`, `ReorderedDelta`, `CorruptedChecksum`, `CrossedBook`, `StaleFeed`).
pub fn build_fault_events(spec: &FaultSpec) -> Result<Vec<EngineEvent>, FaultError> {
    let session = match spec.mode {
        FaultMode::DroppedDelta | FaultMode::ReorderedDelta => build_collision_free_session(spec)?,
        _ => build_clean_session(
            &spec.symbol,
            spec.seed,
            spec.max_depth,
            spec.max_staleness,
            6,
            0,
        )?,
    };
    let mut events = Vec::with_capacity(14);
    events.push(session.connect);
    events.push(session.snapshot);

    match spec.mode {
        FaultMode::DroppedDelta => {
            // Keep D0, D1; drop D2; emit D3, D4, D5 verbatim (original wire checksums
            // preserved) so D3 triggers ChecksumMismatch at seq=4 and D4/D5 are suppressed.
            events.push(session.deltas[0].clone());
            events.push(session.deltas[1].clone());
            events.push(session.deltas[3].clone());
            events.push(session.deltas[4].clone());
            events.push(session.deltas[5].clone());

            append_recovery_tail(
                &mut events,
                &spec.symbol,
                &session.final_book,
                session.last_receipt_ns,
                session.step_ns,
                spec.seed,
            )?;
        }
        FaultMode::ReorderedDelta => {
            // Keep D0, D1; swap D2 and D3 while preserving monotonic receipt_ns slots
            // and original wire checksums so D3 diverges at seq=4 due to missing D2.
            events.push(session.deltas[0].clone());
            events.push(session.deltas[1].clone());

            let mut d2 = session.deltas[2].clone();
            let mut d3 = session.deltas[3].clone();
            let d2_rcpt = d2.receipt_time();
            let d3_rcpt = d3.receipt_time();

            if let EngineEvent::Delta { timestamps, .. } = &mut d3 {
                timestamps.receipt = d2_rcpt;
            }
            if let EngineEvent::Delta { timestamps, .. } = &mut d2 {
                timestamps.receipt = d3_rcpt;
            }

            events.push(d3);
            events.push(d2);
            events.push(session.deltas[4].clone());
            events.push(session.deltas[5].clone());

            append_recovery_tail(
                &mut events,
                &spec.symbol,
                &session.final_book,
                session.last_receipt_ns,
                session.step_ns,
                spec.seed,
            )?;
        }
        FaultMode::CorruptedChecksum => {
            // Keep D0, D1; corrupt D2's wire quantity while preserving its original
            // wire CRC32 verbatim (retrying quantity perturbation if a 1-in-2^32
            // collision ever occurred).
            events.push(session.deltas[0].clone());
            events.push(session.deltas[1].clone());

            let mut corrupted_d2 = session.deltas[2].clone();
            if let EngineEvent::Delta {
                bids,
                asks,
                checksum,
                ..
            } = &mut corrupted_d2
            {
                let original_qty = bids
                    .first()
                    .map(|l| l.qty.as_decimal().mantissa())
                    .ok_or_else(|| FaultError::InvariantViolation {
                        mode: FaultMode::CorruptedChecksum,
                        detail: "D2 unexpectedly missing bid level".to_owned(),
                    })?;

                let mut diverged = false;
                for attempt in 1..=MAX_CRC_COLLISION_RETRIES {
                    let bumped = original_qty.saturating_add(attempt * 10_000);
                    bids[0].qty = qty_from_micros(bumped)?;
                    let mut probe = session.book_before_delta[2].clone();
                    probe.apply_delta(bids.iter().copied(), asks.iter().copied());
                    if kraken_crc32(&probe) != *checksum {
                        diverged = true;
                        break;
                    }
                }
                if !diverged {
                    return Err(FaultError::InvariantViolation {
                        mode: FaultMode::CorruptedChecksum,
                        detail: "wire quantity corruption failed to diverge CRC32".to_owned(),
                    });
                }
            }
            events.push(corrupted_d2);
            events.push(session.deltas[3].clone());
            events.push(session.deltas[4].clone());
            events.push(session.deltas[5].clone());

            append_recovery_tail(
                &mut events,
                &spec.symbol,
                &session.final_book,
                session.last_receipt_ns,
                session.step_ns,
                spec.seed,
            )?;
        }
        FaultMode::CrossedBook => {
            // Keep D0, D1; replace D2 with a crossed bid (> best_ask) whose CRC32
            // is recomputed validly so the CrossedBook guard fires independently of CRC32.
            events.push(session.deltas[0].clone());
            events.push(session.deltas[1].clone());

            let mut crossed_book = session.book_before_delta[2].clone();
            let best_ask =
                crossed_book
                    .best_ask()
                    .ok_or_else(|| FaultError::InvariantViolation {
                        mode: FaultMode::CrossedBook,
                        detail: "baseline book unexpectedly missing best ask".to_owned(),
                    })?;
            let crossed_price_cents = best_ask.price.as_decimal().mantissa().saturating_add(10);
            let crossed_bid = Level::new(
                price_from_cents(crossed_price_cents)?,
                qty_from_micros(125_000_000)?,
            );
            crossed_book.apply_delta([crossed_bid], std::iter::empty());
            let valid_crossed_crc = kraken_crc32(&crossed_book);

            let d2_timestamps = match &session.deltas[2] {
                EngineEvent::Delta { timestamps, .. } => *timestamps,
                _ => unreachable!("delta list contains only deltas"),
            };

            events.push(EngineEvent::Delta {
                symbol: spec.symbol.clone(),
                timestamps: d2_timestamps,
                bids: vec![crossed_bid],
                asks: Vec::new(),
                checksum: valid_crossed_crc,
            });
            events.push(session.deltas[3].clone());
            events.push(session.deltas[4].clone());
            events.push(session.deltas[5].clone());

            append_recovery_tail(
                &mut events,
                &spec.symbol,
                &session.final_book,
                session.last_receipt_ns,
                session.step_ns,
                spec.seed,
            )?;
        }
        FaultMode::StaleFeed => {
            // Keep D0, D1, D2; inject a deterministic Tick strictly exceeding
            // `max_staleness`, then a suppressed post-gap delta, then clean resync recovery.
            events.push(session.deltas[0].clone());
            events.push(session.deltas[1].clone());
            events.push(session.deltas[2].clone());

            let limit_ns = u64::try_from(spec.max_staleness.as_nanos()).map_err(|_| {
                FaultError::InvalidConfiguration {
                    detail: "max_staleness exceeds u64 nanosecond timestamp range".to_owned(),
                }
            })?;
            let stale_margin_ns = 1_000_000_000u64.min(limit_ns.max(1));
            let last_live_rcpt = session.deltas[2].receipt_time().as_nanos();
            let stale_tick_ns = checked_add_ns(
                checked_add_ns(last_live_rcpt, limit_ns, "stale tick base")?,
                stale_margin_ns,
                "stale tick margin",
            )?;
            events.push(EngineEvent::Tick {
                now: ReceiptTimeNs::new(stale_tick_ns),
            });

            // A post-invalidation delta that must be suppressed while Invalidated.
            let mut suppressed_delta = session.deltas[3].clone();
            let post_gap_step = if session.step_ns == 0 {
                0
            } else {
                100_000_000u64.min(session.step_ns)
            };
            let post_gap_rcpt =
                checked_add_ns(stale_tick_ns, post_gap_step, "post-stale delta receipt")?;
            let post_gap_exch = post_gap_rcpt.saturating_sub(if post_gap_step == 0 {
                0
            } else {
                1_000_000u64.min(post_gap_step / 2)
            });
            if let EngineEvent::Delta { timestamps, .. } = &mut suppressed_delta {
                *timestamps = EventTimestamps::new(
                    ExchangeTimeNs::new(post_gap_exch),
                    ReceiptTimeNs::new(post_gap_rcpt),
                );
            }
            events.push(suppressed_delta);

            append_recovery_tail(
                &mut events,
                &spec.symbol,
                &session.final_book,
                post_gap_rcpt,
                session.step_ns,
                spec.seed,
            )?;
        }
        FaultMode::TornJournal => {
            // Clean stream whose persistence layer undergoes deterministic mid-write truncation.
            events.extend(session.deltas);
        }
    }

    Ok(events)
}

/// Executes one deterministic fault scenario, verifies exact fault detection,
/// zero non-live quote emission, recovery, and bit-identical double replay.
pub fn run_fault_scenario(spec: &FaultSpec) -> Result<FaultScenarioReport, FaultError> {
    match spec.mode {
        FaultMode::TornJournal => run_torn_journal_scenario(spec),
        _ => run_stream_fault_scenario(spec),
    }
}

fn run_stream_fault_scenario(spec: &FaultSpec) -> Result<FaultScenarioReport, FaultError> {
    let events = build_fault_events(spec)?;
    let total_events = events.len() as u64;
    let config = spec.engine_config();

    let report_a = replay_events(config.clone(), events.clone())?;
    let report_b = replay_events(config, events)?;
    let double_replay_identical =
        report_a == report_b && report_a.trace_sha256 == report_b.trace_sha256;

    // Exact sequence numbers where the injected fault MUST fire:
    // - Connect(0), Snapshot(1), D0(2), D1(3), FaultEvent(4) for Dropped/Reordered/Corrupted/Crossed
    // - Connect(0), Snapshot(1), D0(2), D1(3), D2(4), StaleTick(5) for StaleFeed
    let detected = match spec.mode {
        FaultMode::DroppedDelta => {
            report_a
                .first_invalidation
                .as_ref()
                .is_some_and(|inv| inv.seq == 4 && inv.cause.starts_with("checksum_mismatch("))
                && report_a.stats.invalidations == 1
                && report_a.stats.checksum_mismatches == 1
                && report_a.stats.crossed_books == 0
                && report_a.stats.stale_events == 0
                // Offending D3 plus two post-invalidation deltas (D4, D5) suppressed.
                && report_a.stats.quotes_suppressed == 3
        }
        FaultMode::ReorderedDelta | FaultMode::CorruptedChecksum => {
            report_a
                .first_invalidation
                .as_ref()
                .is_some_and(|inv| inv.seq == 4 && inv.cause.starts_with("checksum_mismatch("))
                && report_a.stats.invalidations == 1
                && report_a.stats.checksum_mismatches == 1
                && report_a.stats.crossed_books == 0
                && report_a.stats.stale_events == 0
                // Offending delta plus three post-invalidation deltas suppressed.
                && report_a.stats.quotes_suppressed == 4
        }
        FaultMode::CrossedBook => {
            report_a
                .first_invalidation
                .as_ref()
                .is_some_and(|inv| inv.seq == 4 && inv.cause.starts_with("crossed_book("))
                && report_a.stats.invalidations == 1
                && report_a.stats.crossed_books == 1
                && report_a.stats.checksum_mismatches == 0
                && report_a.stats.stale_events == 0
                // Offending crossed delta plus three post-invalidation deltas suppressed.
                && report_a.stats.quotes_suppressed == 4
        }
        FaultMode::StaleFeed => {
            report_a
                .first_invalidation
                .as_ref()
                .is_some_and(|inv| inv.seq == 5 && inv.cause.starts_with("stale_feed("))
                && report_a.stats.invalidations == 1
                && report_a.stats.stale_events == 1
                && report_a.stats.checksum_mismatches == 0
                && report_a.stats.crossed_books == 0
                // Post-stale delta suppressed while Invalidated.
                && report_a.stats.quotes_suppressed == 1
        }
        FaultMode::TornJournal => unreachable!(),
    };

    let recovered = report_a.final_state == "Live"
        && report_a.stats.resyncs_completed == 1
        && report_a.stats.snapshots_applied == 2
        && report_a.stats.events_processed == total_events
        && report_a
            .last_quote
            .as_ref()
            .is_some_and(|q| q.seq == total_events - 1);
    let zero_leaks = report_a.stats.non_live_quotes_emitted == 0;
    let passed = detected && recovered && zero_leaks && double_replay_identical;

    Ok(FaultScenarioReport {
        mode: spec.mode,
        mode_label: spec.mode.label().to_owned(),
        description: spec.mode.description().to_owned(),
        seed: spec.seed,
        symbol: spec.symbol.as_str().to_owned(),
        expected_detection: spec.mode.expected_detection().to_owned(),
        detected,
        recovered,
        double_replay_identical,
        passed,
        journal_recovery: None,
        replay: report_a,
    })
}

fn run_torn_journal_scenario(spec: &FaultSpec) -> Result<FaultScenarioReport, FaultError> {
    // Generate 7 deltas: first 6 (8 total frames with Connect+Snapshot) are cleanly committed;
    // the 7th delta (frame seq 8) is truncated mid-write to simulate a power-loss crash.
    let session = build_clean_session(
        &spec.symbol,
        spec.seed,
        spec.max_depth,
        spec.max_staleness,
        7,
        0,
    )?;
    let committed_events: Vec<EngineEvent> = std::iter::once(session.connect)
        .chain(std::iter::once(session.snapshot))
        .chain(session.deltas[..6].iter().cloned())
        .collect();
    let crashed_tail_event = &session.deltas[6];

    let temp_dir = ScopedTempDir::new("bookguard_fault_torn", spec.seed)?;
    let journal_path = temp_dir.path().join("session.bgj");
    let manifest_path = temp_dir.path().join("session.manifest.json");

    let (committed_frames, committed_bytes, trailing_frame_len) = {
        let mut writer = JournalWriter::create_new(&journal_path, SyncMode::AlwaysFsync)?;
        for ev in &committed_events {
            writer.append_event(ev)?;
        }
        let committed_frames = writer.next_seq();
        let committed_bytes = writer.bytes_written();
        let receipt = writer.append_event(crashed_tail_event)?;
        (committed_frames, committed_bytes, receipt.frame_bytes)
    };

    if trailing_frame_len <= FRAME_HEADER_LEN as u64 + 1 {
        return Err(FaultError::InvariantViolation {
            mode: FaultMode::TornJournal,
            detail: format!("trailing frame too short to tear: {trailing_frame_len}"),
        });
    }

    // Even seeds cut mid-header (1..16 bytes); odd seeds cut mid-payload (16..frame_len).
    let mut rng = SplitMix64::new(spec.seed ^ 0x7049_7A11_DEAD_BEEF);
    let cut_bytes = if spec.seed % 2 == 0 {
        1 + rng.gen_range((FRAME_HEADER_LEN - 1) as u64)
    } else {
        let payload_span = trailing_frame_len - FRAME_HEADER_LEN as u64 - 1;
        FRAME_HEADER_LEN as u64 + 1 + rng.gen_range(payload_span.max(1))
    };

    let full_bytes = fs::read(&journal_path)?;
    let expected_committed_bytes = full_bytes[..committed_bytes as usize].to_vec();
    let expected_committed_sha256 = sha256_bytes_hex(&expected_committed_bytes);
    let torn_len = committed_bytes + cut_bytes;
    let expected_quarantine_bytes =
        full_bytes[committed_bytes as usize..torn_len as usize].to_vec();

    // Truncate journal file in place to simulate an interrupted frame write.
    {
        let file = OpenOptions::new().write(true).open(&journal_path)?;
        file.set_len(torn_len)?;
        file.sync_all()?;
    }

    // 1. Strict reader must reject the torn tail.
    let strict_read_rejected = matches!(
        read_journal_strict(&journal_path),
        Err(JournalError::TornTailUnrecovered(_))
    );

    // 2. Quarantine-before-truncate crash recovery.
    let recovery = recover_journal(&journal_path)?;
    let quarantine_exact_match = match recovery.quarantine_path.as_deref() {
        Some(qpath) => fs::read(qpath).is_ok_and(|bytes| bytes == expected_quarantine_bytes),
        None => false,
    };
    let recovered_file_bytes = fs::read(&journal_path)?;
    let committed_prefix_exact_match = recovered_file_bytes == expected_committed_bytes;

    // 3. Generate and verify SHA-256 manifest over recovered journal, confirming it
    //    matches the pre-crash committed bytes digest verbatim.
    let manifest = SessionManifest::from_journal(&journal_path, &spec.symbol, spec.max_depth)?;
    manifest.write_to(&manifest_path)?;
    let manifest_verified = manifest.verify_journal(&journal_path).is_ok()
        && manifest.journal_sha256 == expected_committed_sha256;

    // 4. Double-replay the recovered, manifest-verified binary journal and verify it
    //    matches direct replay of the pre-crash committed event prefix.
    let config = spec.engine_config();
    let direct_expected = replay_events(config.clone(), committed_events)?;
    let report_a = replay_journal(config.clone(), &journal_path, Some(&manifest_path))?;
    let report_b = replay_journal(config, &journal_path, Some(&manifest_path))?;
    let double_replay_identical = report_a == report_b
        && report_a.trace_sha256 == report_b.trace_sha256
        && report_a == direct_expected;

    let detected =
        strict_read_rejected && recovery.truncated_bytes == cut_bytes && quarantine_exact_match;
    let recovered = committed_prefix_exact_match
        && recovery.valid_frames == committed_frames
        && recovery.valid_bytes == committed_bytes
        && manifest_verified
        && report_a.final_state == "Live"
        && report_a.stats.events_processed == committed_frames
        && report_a.stats.invalidations == 0;
    let zero_leaks = report_a.stats.non_live_quotes_emitted == 0;
    let passed = detected && recovered && zero_leaks && double_replay_identical;

    let summary = JournalRecoverySummary {
        committed_frames_before_crash: committed_frames,
        committed_bytes_before_crash: committed_bytes,
        truncated_bytes: recovery.truncated_bytes,
        quarantined_bytes: expected_quarantine_bytes.len() as u64,
        quarantine_exact_match,
        committed_prefix_exact_match,
        strict_read_rejected,
        tail_reason: recovery.tail_reason.unwrap_or_else(|| "unknown".to_owned()),
        recovered_frames: recovery.valid_frames,
        recovered_bytes: recovery.valid_bytes,
        manifest_verified,
    };

    Ok(FaultScenarioReport {
        mode: FaultMode::TornJournal,
        mode_label: FaultMode::TornJournal.label().to_owned(),
        description: FaultMode::TornJournal.description().to_owned(),
        seed: spec.seed,
        symbol: spec.symbol.as_str().to_owned(),
        expected_detection: FaultMode::TornJournal.expected_detection().to_owned(),
        detected,
        recovered,
        double_replay_identical,
        passed,
        journal_recovery: Some(summary),
        replay: report_a,
    })
}

/// Runs a selected set of fault modes under a deterministic seed and returns an
/// aggregated [`FaultSuiteReport`].
pub fn run_fault_suite(
    symbol: &Symbol,
    seed: u64,
    modes: &[FaultMode],
) -> Result<FaultSuiteReport, FaultError> {
    let mut scenarios = Vec::with_capacity(modes.len());
    for &mode in modes {
        let spec = FaultSpec::new(mode, seed, symbol.clone());
        scenarios.push(run_fault_scenario(&spec)?);
    }

    let scenarios_run = scenarios.len();
    let faults_detected = scenarios.iter().filter(|s| s.detected).count();
    let faults_recovered = scenarios.iter().filter(|s| s.recovered).count();
    let total_non_live_leaks = scenarios
        .iter()
        .map(|s| s.replay.stats.non_live_quotes_emitted)
        .sum();
    let all_deterministic = scenarios.iter().all(|s| s.double_replay_identical);
    let all_passed = scenarios.iter().all(|s| s.passed);

    Ok(FaultSuiteReport {
        engine_version: VERSION.to_owned(),
        seed,
        symbol: symbol.as_str().to_owned(),
        scenarios_run,
        faults_detected,
        faults_recovered,
        total_non_live_leaks,
        all_deterministic,
        all_passed,
        scenarios,
    })
}

/// Convenience entry point running all six deterministic fault modes.
pub fn run_all_fault_scenarios(symbol: &Symbol, seed: u64) -> Result<FaultSuiteReport, FaultError> {
    run_fault_suite(symbol, seed, &FaultMode::ALL)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn btc_usd() -> Symbol {
        Symbol::parse("BTC/USD").expect("valid symbol")
    }

    #[test]
    fn fault_mode_parse_supports_kebab_and_snake_case() {
        for mode in FaultMode::ALL {
            assert_eq!(FaultMode::parse(mode.slug()).unwrap(), mode);
            let snake = mode.slug().replace('-', "_");
            assert_eq!(FaultMode::parse(&snake).unwrap(), mode);
        }
        assert!(FaultMode::parse("not-a-fault").is_err());
    }

    #[test]
    fn clean_session_replays_live_with_zero_invalidations() {
        let sym = btc_usd();
        let events = generate_clean_events(&sym, DEFAULT_FAULT_SEED, Some(10), 8).unwrap();
        let cfg = EngineConfig::new(sym, Some(10), Duration::from_secs(5));
        let report = replay_events(cfg, events).unwrap();

        assert_eq!(report.final_state, "Live");
        assert_eq!(report.stats.invalidations, 0);
        assert_eq!(report.stats.quotes_emitted, 9); // 1 snapshot + 8 deltas
        assert_eq!(report.stats.quotes_suppressed, 0);
        assert_eq!(report.stats.non_live_quotes_emitted, 0);
    }

    #[test]
    fn all_six_fault_modes_pass_detect_recover_and_reproduce_deterministically() {
        let sym = btc_usd();
        let suite_a = run_all_fault_scenarios(&sym, DEFAULT_FAULT_SEED).unwrap();
        let suite_b = run_all_fault_scenarios(&sym, DEFAULT_FAULT_SEED).unwrap();

        assert_eq!(suite_a, suite_b);
        assert_eq!(suite_a.scenarios_run, 6);
        assert_eq!(suite_a.faults_detected, 6);
        assert_eq!(suite_a.faults_recovered, 6);
        assert_eq!(suite_a.total_non_live_leaks, 0);
        assert!(suite_a.all_deterministic);
        assert!(suite_a.all_passed);

        let by_mode = |m: FaultMode| {
            suite_a
                .scenarios
                .iter()
                .find(|s| s.mode == m)
                .expect("mode present")
        };

        for mode in [
            FaultMode::DroppedDelta,
            FaultMode::ReorderedDelta,
            FaultMode::CorruptedChecksum,
        ] {
            let sc = by_mode(mode);
            let inv = sc.replay.first_invalidation.as_ref().unwrap();
            assert_eq!(inv.seq, 4);
            assert!(inv.cause.starts_with("checksum_mismatch("));
            assert_eq!(sc.replay.stats.invalidations, 1);
            assert_eq!(sc.replay.stats.checksum_mismatches, 1);
        }

        let crossed = by_mode(FaultMode::CrossedBook);
        let crossed_inv = crossed.replay.first_invalidation.as_ref().unwrap();
        assert_eq!(crossed_inv.seq, 4);
        assert!(crossed_inv.cause.starts_with("crossed_book("));
        assert_eq!(crossed.replay.stats.checksum_mismatches, 0);
        assert_eq!(crossed.replay.stats.crossed_books, 1);

        let stale = by_mode(FaultMode::StaleFeed);
        let stale_inv = stale.replay.first_invalidation.as_ref().unwrap();
        assert_eq!(stale_inv.seq, 5);
        assert!(stale_inv.cause.starts_with("stale_feed("));
        assert_eq!(stale.replay.stats.stale_events, 1);

        let torn = by_mode(FaultMode::TornJournal);
        let jr = torn.journal_recovery.as_ref().unwrap();
        assert!(jr.strict_read_rejected);
        assert!(jr.quarantine_exact_match);
        assert!(jr.committed_prefix_exact_match);
        assert!(jr.manifest_verified);
        assert_eq!(jr.recovered_frames, jr.committed_frames_before_crash);
    }

    #[test]
    fn fault_modes_handle_depth_one_large_depth_tight_and_zero_staleness_and_reject_unrepresentable_max()
     {
        let sym = btc_usd();

        // Depth 1, tight staleness (300ms), zero staleness, and huge depth (200_000) must all
        // genuinely trigger each mode's exact mechanism without checksum faking or underflow.
        for depth in [Some(1), Some(3), Some(200_000), None] {
            for staleness in [
                Duration::ZERO,
                Duration::from_millis(300),
                Duration::from_secs(5),
            ] {
                for mode in FaultMode::ALL {
                    let spec = FaultSpec {
                        mode,
                        seed: 0,
                        symbol: sym.clone(),
                        max_depth: depth,
                        max_staleness: staleness,
                    };
                    let report = run_fault_scenario(&spec).unwrap_or_else(|e| {
                        panic!("mode={mode} depth={depth:?} staleness={staleness:?} failed: {e}")
                    });
                    assert!(
                        report.passed,
                        "mode={mode} depth={depth:?} staleness={staleness:?} did not pass: {report:?}"
                    );
                }
            }
        }

        // Unrepresentable Duration::MAX for StaleFeed must return InvalidConfiguration cleanly.
        let max_stale = FaultSpec {
            mode: FaultMode::StaleFeed,
            seed: 0,
            symbol: sym.clone(),
            max_depth: Some(10),
            max_staleness: Duration::MAX,
        };
        assert!(matches!(
            run_fault_scenario(&max_stale),
            Err(FaultError::InvalidConfiguration { .. })
        ));

        // Zero max_depth must fail cleanly with BookError::InvalidMaxDepth.
        let zero_depth = FaultSpec {
            mode: FaultMode::DroppedDelta,
            seed: 0,
            symbol: sym,
            max_depth: Some(0),
            max_staleness: Duration::from_secs(5),
        };
        assert!(matches!(
            run_fault_scenario(&zero_depth),
            Err(FaultError::Book(BookError::InvalidDepth { depth: 0 }))
        ));
    }

    #[test]
    fn torn_journal_exercises_both_mid_header_and_mid_payload_cuts() {
        let sym = btc_usd();
        let even_report =
            run_fault_scenario(&FaultSpec::new(FaultMode::TornJournal, 42, sym.clone())).unwrap();
        let odd_report =
            run_fault_scenario(&FaultSpec::new(FaultMode::TornJournal, 43, sym)).unwrap();

        assert!(even_report.passed);
        assert!(odd_report.passed);
        assert!(
            even_report
                .journal_recovery
                .as_ref()
                .unwrap()
                .tail_reason
                .contains("truncated frame header")
        );
        assert!(
            odd_report
                .journal_recovery
                .as_ref()
                .unwrap()
                .tail_reason
                .contains("truncated frame payload")
        );
    }

    #[test]
    fn different_seeds_produce_distinct_valid_traces() {
        let sym = btc_usd();
        let a =
            run_fault_scenario(&FaultSpec::new(FaultMode::CrossedBook, 1, sym.clone())).unwrap();
        let b = run_fault_scenario(&FaultSpec::new(FaultMode::CrossedBook, 2, sym)).unwrap();
        assert!(a.passed);
        assert!(b.passed);
        assert_ne!(a.replay.trace_sha256, b.replay.trace_sha256);
    }

    #[test]
    fn suite_text_report_contains_all_six_modes_and_pass_verdict() {
        let sym = btc_usd();
        let suite = run_all_fault_scenarios(&sym, DEFAULT_FAULT_SEED).unwrap();
        let text = suite.format_text();
        for mode in FaultMode::ALL {
            assert!(
                text.contains(mode.slug()),
                "missing {} in text report",
                mode.slug()
            );
        }
        assert!(text.contains("non_live_leaks=0"));
        assert!(text.contains("verdict=PASS"));
    }
}
