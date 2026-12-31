use std::error::Error;
use std::fmt;
use std::fs;
use std::io;
use std::path::Path;

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::VERSION;
use crate::error::BookError;
use crate::journal::{
    JournalError, JournalRecord, SessionManifest, encode_hex_lower, read_journal_strict,
};
use crate::state::{BookEngine, EngineConfig, EngineEvent, EngineStats, Quote, StateTransition};

/// Domain separator and version prefix for canonical SHA-256 replay trace hashing.
const TRACE_HASH_PREFIX: &[u8] = b"BGTR\x01";

/// Serializable summary of an emitted verified quote for replay diagnostics.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplayQuoteSummary {
    pub seq: u64,
    pub exchange_ns: u64,
    pub receipt_ns: u64,
    pub best_bid_price: Option<String>,
    pub best_bid_qty: Option<String>,
    pub best_ask_price: Option<String>,
    pub best_ask_qty: Option<String>,
    pub spread: Option<String>,
    pub bid_depth: usize,
    pub ask_depth: usize,
    pub checksum: u32,
}

impl ReplayQuoteSummary {
    fn from_quote(seq: u64, quote: &Quote) -> Self {
        Self {
            seq,
            exchange_ns: quote.timestamps.exchange.as_nanos(),
            receipt_ns: quote.timestamps.receipt.as_nanos(),
            best_bid_price: quote.best_bid.map(|l| l.price.to_string()),
            best_bid_qty: quote.best_bid.map(|l| l.qty.to_string()),
            best_ask_price: quote.best_ask.map(|l| l.price.to_string()),
            best_ask_qty: quote.best_ask.map(|l| l.qty.to_string()),
            spread: quote.spread.map(|s| s.to_string()),
            bid_depth: quote.bid_depth,
            ask_depth: quote.ask_depth,
            checksum: quote.checksum,
        }
    }
}

/// Serializable state-transition entry recorded during deterministic replay.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplayTransition {
    pub seq: u64,
    pub at_ns: u64,
    pub from: String,
    pub to: String,
    pub cause: String,
}

impl From<&StateTransition> for ReplayTransition {
    fn from(tr: &StateTransition) -> Self {
        Self {
            seq: tr.seq,
            at_ns: tr.at.as_nanos(),
            from: tr.from.to_string(),
            to: tr.to.to_string(),
            cause: tr.cause.clone(),
        }
    }
}

/// Serializable counters emitted in [`ReplayReport`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplayStats {
    pub events_processed: u64,
    pub snapshots_applied: u64,
    pub deltas_applied: u64,
    pub quotes_emitted: u64,
    pub quotes_suppressed: u64,
    pub non_live_quotes_emitted: u64,
    pub invalidations: u64,
    pub resyncs_completed: u64,
    pub checksum_mismatches: u64,
    pub crossed_books: u64,
    pub stale_events: u64,
}

impl ReplayStats {
    fn from_engine_stats(stats: &EngineStats, non_live_quotes_emitted: u64) -> Self {
        Self {
            events_processed: stats.events_processed,
            snapshots_applied: stats.snapshots_applied,
            deltas_applied: stats.deltas_applied,
            quotes_emitted: stats.quotes_emitted,
            quotes_suppressed: stats.quotes_suppressed,
            non_live_quotes_emitted,
            invalidations: stats.invalidations,
            resyncs_completed: stats.resyncs_completed,
            checksum_mismatches: stats.checksum_mismatches,
            crossed_books: stats.crossed_books,
            stale_events: stats.stale_events,
        }
    }
}

/// Deterministic offline replay output and canonical SHA-256 execution trace digest.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplayReport {
    pub engine_version: String,
    pub symbol: String,
    pub max_depth: Option<usize>,
    pub max_staleness_ms: u64,
    pub final_state: String,
    pub stats: ReplayStats,
    pub first_invalidation: Option<ReplayTransition>,
    pub transitions: Vec<ReplayTransition>,
    pub last_quote: Option<ReplayQuoteSummary>,
    pub trace_sha256: String,
}

impl ReplayReport {
    /// Renders a concise, deterministic human-readable replay summary.
    #[must_use]
    pub fn format_text(&self) -> String {
        let mut lines = Vec::new();
        lines.push(format!(
            "BookGuard Replay Report ({} | symbol={} | depth={})",
            self.engine_version,
            self.symbol,
            self.max_depth
                .map_or_else(|| "unbounded".to_owned(), |d| d.to_string())
        ));
        lines.push(format!("  Final state:        {}", self.final_state));
        lines.push(format!(
            "  Events processed:   {}",
            self.stats.events_processed
        ));
        lines.push(format!(
            "  Snapshots / Deltas: {} / {}",
            self.stats.snapshots_applied, self.stats.deltas_applied
        ));
        lines.push(format!(
            "  Quotes emitted:     {} (suppressed={}, non_live_leaks={})",
            self.stats.quotes_emitted,
            self.stats.quotes_suppressed,
            self.stats.non_live_quotes_emitted
        ));
        lines.push(format!(
            "  Invalidations:      {} (checksum={}, crossed={}, stale={})",
            self.stats.invalidations,
            self.stats.checksum_mismatches,
            self.stats.crossed_books,
            self.stats.stale_events
        ));
        lines.push(format!(
            "  Resyncs completed:  {}",
            self.stats.resyncs_completed
        ));
        if let Some(ref inv) = self.first_invalidation {
            lines.push(format!(
                "  First divergence:   seq={} at={}ns ({} -> {}) cause={}",
                inv.seq, inv.at_ns, inv.from, inv.to, inv.cause
            ));
        } else {
            lines.push("  First divergence:   none".to_owned());
        }
        if let Some(ref q) = self.last_quote {
            lines.push(format!(
                "  Last live quote:    seq={} bid={}@{} ask={}@{} spread={} crc32={}",
                q.seq,
                q.best_bid_price.as_deref().unwrap_or("-"),
                q.best_bid_qty.as_deref().unwrap_or("-"),
                q.best_ask_price.as_deref().unwrap_or("-"),
                q.best_ask_qty.as_deref().unwrap_or("-"),
                q.spread.as_deref().unwrap_or("-"),
                q.checksum
            ));
        }
        lines.push(format!("  Trace SHA-256:      {}", self.trace_sha256));
        lines.join("\n")
    }
}

/// Errors produced when loading or executing an offline replay.
#[derive(Debug)]
pub enum ReplayError {
    Io(io::Error),
    Book(BookError),
    Journal(JournalError),
    InvalidJsonl { line: usize, detail: String },
}

impl fmt::Display for ReplayError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(err) => write!(f, "replay I/O error: {err}"),
            Self::Book(err) => write!(f, "replay book configuration/domain error: {err}"),
            Self::Journal(err) => write!(f, "replay journal error: {err}"),
            Self::InvalidJsonl { line, detail } => {
                write!(f, "invalid JSONL record on line {line}: {detail}")
            }
        }
    }
}

impl Error for ReplayError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Io(err) => Some(err),
            Self::Book(err) => Some(err),
            Self::Journal(err) => Some(err),
            Self::InvalidJsonl { .. } => None,
        }
    }
}

impl From<io::Error> for ReplayError {
    fn from(err: io::Error) -> Self {
        Self::Io(err)
    }
}

impl From<BookError> for ReplayError {
    fn from(err: BookError) -> Self {
        Self::Book(err)
    }
}

impl From<JournalError> for ReplayError {
    fn from(err: JournalError) -> Self {
        Self::Journal(err)
    }
}

#[derive(Serialize)]
struct TraceHeader<'a> {
    symbol: &'a str,
    max_depth: Option<usize>,
    max_staleness_ns: u128,
}

#[derive(Serialize)]
struct TraceStep<'a> {
    seq: u64,
    event_kind: &'a str,
    receipt_ns: u64,
    state: String,
    suppressed: bool,
    transition: Option<ReplayTransition>,
    quote: Option<&'a ReplayQuoteSummary>,
}

fn update_length_prefixed(hasher: &mut Sha256, bytes: &[u8]) {
    let len_le = (bytes.len() as u64).to_le_bytes();
    hasher.update(len_le);
    hasher.update(bytes);
}

/// Deterministically replays an iterator of [`EngineEvent`] values through a fresh
/// [`BookEngine`], computing a canonical length-prefixed SHA-256 trace digest across
/// configuration and every structured step record (immune to delimiter/newline injection).
pub fn replay_events(
    config: EngineConfig,
    events: impl IntoIterator<Item = EngineEvent>,
) -> Result<ReplayReport, ReplayError> {
    let max_staleness_ms = u64::try_from(config.max_staleness.as_millis()).unwrap_or(u64::MAX);
    let max_staleness_ns = config.max_staleness.as_nanos();
    let symbol = config.symbol.as_str().to_owned();
    let max_depth = config.max_depth;

    let mut engine = BookEngine::new(config)?;
    let mut trace_hasher = Sha256::new();
    trace_hasher.update(TRACE_HASH_PREFIX);

    let header_bytes = serde_json::to_vec(&TraceHeader {
        symbol: &symbol,
        max_depth,
        max_staleness_ns,
    })
    .expect("TraceHeader serialization cannot fail");
    update_length_prefixed(&mut trace_hasher, &header_bytes);

    let mut non_live_quotes_emitted: u64 = 0;
    let mut last_quote: Option<ReplayQuoteSummary> = None;

    for event in events {
        let kind = event.kind();
        let receipt_ns = event.receipt_time().as_nanos();
        let outcome = engine.process(event);

        if !outcome.state.is_live() && outcome.emitted_quote.is_some() {
            non_live_quotes_emitted += 1;
        }

        let quote_summary = outcome
            .emitted_quote
            .as_ref()
            .map(|q| ReplayQuoteSummary::from_quote(outcome.seq, q));

        if let Some(ref summary) = quote_summary {
            last_quote = Some(summary.clone());
        }

        let step = TraceStep {
            seq: outcome.seq,
            event_kind: kind,
            receipt_ns,
            state: outcome.state.to_string(),
            suppressed: outcome.suppressed,
            transition: outcome.transition.as_ref().map(ReplayTransition::from),
            quote: quote_summary.as_ref(),
        };
        let step_bytes = serde_json::to_vec(&step).expect("TraceStep serialization cannot fail");
        update_length_prefixed(&mut trace_hasher, &step_bytes);
    }

    let transitions: Vec<ReplayTransition> = engine
        .transitions()
        .iter()
        .map(ReplayTransition::from)
        .collect();
    let first_invalidation = engine
        .transitions()
        .iter()
        .find(|tr| tr.to.is_invalidated())
        .map(ReplayTransition::from);

    let stats = ReplayStats::from_engine_stats(engine.stats(), non_live_quotes_emitted);
    let trace_sha256 = encode_hex_lower(&trace_hasher.finalize());

    Ok(ReplayReport {
        engine_version: VERSION.to_owned(),
        symbol,
        max_depth,
        max_staleness_ms,
        final_state: engine.state().to_string(),
        stats,
        first_invalidation,
        transitions,
        last_quote,
        trace_sha256,
    })
}

/// Loads and validates a synthetic JSON-lines (`.jsonl`) session file into [`JournalRecord`]s.
pub fn load_jsonl_records(path: impl AsRef<Path>) -> Result<Vec<JournalRecord>, ReplayError> {
    let content = fs::read_to_string(path.as_ref())?;
    let mut records = Vec::new();

    for (idx, raw_line) in content.lines().enumerate() {
        let trimmed = raw_line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        let line_no = idx + 1;
        let record: JournalRecord =
            serde_json::from_str(trimmed).map_err(|err| ReplayError::InvalidJsonl {
                line: line_no,
                detail: err.to_string(),
            })?;
        // Validate domain semantics eagerly.
        record.to_event().map_err(|err| ReplayError::InvalidJsonl {
            line: line_no,
            detail: err.to_string(),
        })?;
        records.push(record);
    }

    Ok(records)
}

/// Deterministically replays a synthetic `.jsonl` session file.
pub fn replay_jsonl(
    config: EngineConfig,
    path: impl AsRef<Path>,
) -> Result<ReplayReport, ReplayError> {
    let records = load_jsonl_records(path)?;
    let events: Vec<EngineEvent> = records
        .iter()
        .map(JournalRecord::to_event)
        .collect::<Result<Vec<_>, _>>()?;
    replay_events(config, events)
}

/// Deterministically replays a binary CRC-framed `.bgj` journal.
///
/// When `manifest_path` is provided:
/// - Rejects any `config.symbol` or `config.max_depth` conflicting with the manifest.
/// - Reads and verifies the journal bytes once (`verify_and_read_journal`), replaying
///   the exact bytes attested by the SHA-256 manifest without reopening the file.
pub fn replay_journal(
    config: EngineConfig,
    journal_path: impl AsRef<Path>,
    manifest_path: Option<&Path>,
) -> Result<ReplayReport, ReplayError> {
    let jpath = journal_path.as_ref();
    let frames = if let Some(mpath) = manifest_path {
        let manifest = SessionManifest::read_from(mpath)?;
        if config.symbol.as_str() != manifest.symbol {
            return Err(JournalError::ManifestMismatch {
                detail: format!(
                    "replay symbol {:?} conflicts with manifest symbol {:?}",
                    config.symbol.as_str(),
                    manifest.symbol
                ),
            }
            .into());
        }
        if config.max_depth != manifest.max_depth {
            return Err(JournalError::ManifestMismatch {
                detail: format!(
                    "replay max_depth {:?} conflicts with manifest max_depth {:?}",
                    config.max_depth, manifest.max_depth
                ),
            }
            .into());
        }
        manifest.verify_and_read_journal(jpath)?
    } else {
        read_journal_strict(jpath)?
    };

    let events: Vec<EngineEvent> = frames
        .iter()
        .map(|f| f.record.to_event())
        .collect::<Result<Vec<_>, _>>()?;
    replay_events(config, events)
}

/// Replays either a `.jsonl` synthetic fixture or a binary `.bgj` journal.
///
/// When `manifest_path` is provided, the target must be a binary journal verified
/// against that SHA-256 manifest.
pub fn replay_path(
    config: EngineConfig,
    path: impl AsRef<Path>,
    manifest_path: Option<&Path>,
) -> Result<ReplayReport, ReplayError> {
    let p = path.as_ref();
    if manifest_path.is_some() {
        return replay_journal(config, p, manifest_path);
    }

    let is_jsonl = p
        .extension()
        .and_then(|e| e.to_str())
        .is_some_and(|ext| ext.eq_ignore_ascii_case("jsonl"));

    if is_jsonl {
        replay_jsonl(config, p)
    } else {
        replay_journal(config, p, None)
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;
    use crate::book::{Level, OrderBook, Symbol};
    use crate::checksum::kraken_crc32;
    use crate::time::{EventTimestamps, ExchangeTimeNs, ReceiptTimeNs};

    fn make_session() -> Vec<EngineEvent> {
        let sym = Symbol::parse("BTC/USD").unwrap();
        let bids = vec![Level::parse("95000.10", "1.5000").unwrap()];
        let asks = vec![Level::parse("95000.20", "0.7500").unwrap()];
        let mut book = OrderBook::with_depth(sym.clone(), 10).unwrap();
        book.apply_snapshot(bids.clone(), asks.clone()).unwrap();
        let snap_crc = kraken_crc32(&book);

        let delta_bids = vec![Level::parse("95000.15", "2.0000").unwrap()];
        book.apply_delta(delta_bids.clone(), []);
        let delta_crc = kraken_crc32(&book);

        vec![
            EngineEvent::Connect {
                at: ReceiptTimeNs::new(1_000_000),
            },
            EngineEvent::Snapshot {
                symbol: sym.clone(),
                timestamps: EventTimestamps::new(
                    ExchangeTimeNs::new(10_000_000),
                    ReceiptTimeNs::new(10_500_000),
                ),
                bids: bids.clone(),
                asks: asks.clone(),
                checksum: snap_crc,
            },
            EngineEvent::Delta {
                symbol: sym.clone(),
                timestamps: EventTimestamps::new(
                    ExchangeTimeNs::new(20_000_000),
                    ReceiptTimeNs::new(20_500_000),
                ),
                bids: delta_bids,
                asks: vec![],
                checksum: delta_crc,
            },
            EngineEvent::Delta {
                symbol: sym.clone(),
                timestamps: EventTimestamps::new(
                    ExchangeTimeNs::new(30_000_000),
                    ReceiptTimeNs::new(30_500_000),
                ),
                bids: vec![Level::parse("95000.15", "3.0000").unwrap()],
                asks: vec![],
                checksum: 0xBAD0_C0DE,
            },
            EngineEvent::Delta {
                symbol: sym.clone(),
                timestamps: EventTimestamps::new(
                    ExchangeTimeNs::new(40_000_000),
                    ReceiptTimeNs::new(40_500_000),
                ),
                bids: vec![Level::parse("95000.18", "1.0000").unwrap()],
                asks: vec![],
                checksum: 12345,
            },
            EngineEvent::RequestResync {
                at: ReceiptTimeNs::new(50_000_000),
            },
            EngineEvent::Snapshot {
                symbol: sym,
                timestamps: EventTimestamps::new(
                    ExchangeTimeNs::new(60_000_000),
                    ReceiptTimeNs::new(60_500_000),
                ),
                bids,
                asks,
                checksum: snap_crc,
            },
        ]
    }

    #[test]
    fn replaying_same_session_twice_is_bit_identical_with_zero_non_live_quotes() {
        let cfg = EngineConfig::new(
            Symbol::parse("BTC/USD").unwrap(),
            Some(10),
            Duration::from_secs(5),
        );
        let events = make_session();

        let r1 = replay_events(cfg.clone(), events.clone()).unwrap();
        let r2 = replay_events(cfg, events).unwrap();

        assert_eq!(r1, r2);
        assert_eq!(
            serde_json::to_string(&r1).unwrap(),
            serde_json::to_string(&r2).unwrap()
        );
        assert_eq!(r1.trace_sha256, r2.trace_sha256);
        assert_eq!(r1.stats.non_live_quotes_emitted, 0);
        assert_eq!(r1.stats.invalidations, 1);
        assert_eq!(r1.stats.resyncs_completed, 1);
        assert_eq!(r1.stats.quotes_emitted, 3);
        assert_eq!(r1.stats.quotes_suppressed, 2);
        assert_eq!(r1.final_state, "Live");
        assert!(r1.first_invalidation.is_some());
    }

    #[test]
    fn structured_trace_hash_prevents_newline_delimiter_injection() {
        let cfg = EngineConfig::new(
            Symbol::parse("BTC/USD").unwrap(),
            Some(10),
            Duration::from_secs(5),
        );

        let injected = vec![
            EngineEvent::Connect {
                at: ReceiptTimeNs::new(1),
            },
            EngineEvent::Disconnect {
                at: ReceiptTimeNs::new(2),
                reason: "x\n2|Tick|3|Disconnected|false".to_owned(),
            },
        ];
        let genuine = vec![
            EngineEvent::Connect {
                at: ReceiptTimeNs::new(1),
            },
            EngineEvent::Disconnect {
                at: ReceiptTimeNs::new(2),
                reason: "x".to_owned(),
            },
            EngineEvent::Tick {
                now: ReceiptTimeNs::new(3),
            },
        ];

        let r_injected = replay_events(cfg.clone(), injected).unwrap();
        let r_genuine = replay_events(cfg, genuine).unwrap();
        assert_ne!(r_injected.trace_sha256, r_genuine.trace_sha256);
    }
}
