#![forbid(unsafe_code)]

//! Isolated async Kraken WebSocket v2 public market-data adapter for BookGuard.
//!
//! Safety & architectural boundaries:
//! - Read-only, unauthenticated public `book` channel ONLY (zero credentials,
//!   zero order-entry endpoints, zero trading execution).
//! - Feeds all incoming wire frames into the pure synchronous [`BookEngine`],
//!   guaranteeing zero quotes emitted while non-`Live`.
//! - Automatically triggers `unsubscribe` -> `subscribe(snapshot=true)` resync
//!   whenever [`BookEngine`] enters [`HealthState::Invalidated`].
//! - All offline tests use a local loopback WebSocket server on `127.0.0.1:0`;
//!   live public Kraken tests are strictly opt-in (`#[ignore]`).

use std::error::Error;
use std::fmt;
use std::path::PathBuf;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use bookguard_core::{
    BookEngine, BookError, EngineConfig, EngineEvent, HealthState, JournalError, JournalWriter,
    KRAKEN_WS_V2_URL, KrakenBookMessage, KrakenWireError, Quote, ReceiptTimeNs, ReplayQuoteSummary,
    SessionManifest, Symbol, SyncMode, VERSION, kraken_subscribe_request,
    kraken_unsubscribe_request, parse_kraken_v2_typed, validate_kraken_depth,
};
use futures_util::{SinkExt, StreamExt};
use serde::{Deserialize, Serialize};
use tokio::time;
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message;

/// Maximum automatic resync cycles permitted within a single live session before
/// terminating with an error to avoid tight reconnect loops on persistent upstream faults.
pub const DEFAULT_MAX_RESYNCS: u64 = 5;

/// Configuration for a read-only Kraken WebSocket v2 live ingestion session.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LiveConfig {
    /// WebSocket endpoint URL (defaults to [`KRAKEN_WS_V2_URL`]).
    pub url: String,
    /// Canonical Kraken v2 symbol (e.g., `"BTC/USD"`).
    pub symbol: Symbol,
    /// Subscription book depth (`10`, `25`, `100`, `500`, or `1000`).
    pub depth: usize,
    /// Feed staleness threshold forwarded to [`EngineConfig`].
    pub max_staleness: Duration,
    /// Stop cleanly after processing this many book messages (`snapshot` + `update`).
    /// `None` runs until `max_duration` expires or the stream closes.
    pub max_book_messages: Option<u64>,
    /// Maximum wall-clock session duration before clean shutdown.
    pub max_duration: Duration,
    /// Maximum automatic resync attempts allowed in one session.
    pub max_resyncs: u64,
    /// Optional opt-in path to write a crash-safe binary `.bgj` capture journal.
    pub capture_journal: Option<PathBuf>,
    /// Optional opt-in path to write a SHA-256 [`SessionManifest`] for `capture_journal`.
    pub capture_manifest: Option<PathBuf>,
}

impl LiveConfig {
    /// Creates a read-only public Kraken WS v2 configuration with sensible defaults.
    pub fn kraken_public(symbol: Symbol, depth: usize) -> Result<Self, LiveError> {
        validate_kraken_depth(depth)?;
        Ok(Self {
            url: KRAKEN_WS_V2_URL.to_owned(),
            symbol,
            depth,
            max_staleness: Duration::from_secs(10),
            max_book_messages: Some(25),
            max_duration: Duration::from_secs(30),
            max_resyncs: DEFAULT_MAX_RESYNCS,
            capture_journal: None,
            capture_manifest: None,
        })
    }
}

/// Summary of a completed read-only live Kraken WS v2 verification session.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LiveSessionReport {
    pub engine_version: String,
    pub url: String,
    pub symbol: String,
    pub depth: usize,
    pub final_state: String,
    pub wire_frames_received: u64,
    pub book_messages_processed: u64,
    pub snapshots_applied: u64,
    pub deltas_applied: u64,
    pub heartbeats_received: u64,
    pub quotes_emitted: u64,
    pub quotes_suppressed: u64,
    pub non_live_quotes_emitted: u64,
    pub invalidations: u64,
    pub checksum_mismatches: u64,
    pub crossed_books: u64,
    pub stale_events: u64,
    pub resyncs_triggered: u64,
    pub resyncs_completed: u64,
    pub wire_parse_errors: u64,
    pub last_quote: Option<ReplayQuoteSummary>,
    pub captured_frames: Option<u64>,
    pub manifest_sha256: Option<String>,
}

impl LiveSessionReport {
    /// Formats a concise human-readable live session summary.
    #[must_use]
    pub fn format_text(&self) -> String {
        let mut lines = Vec::new();
        lines.push(format!(
            "BookGuard Live Kraken WS v2 Report ({} | symbol={} | depth={})",
            self.engine_version, self.symbol, self.depth
        ));
        lines.push(format!("  Endpoint:           {}", self.url));
        lines.push(format!("  Final state:        {}", self.final_state));
        lines.push(format!(
            "  Wire / Book msgs:   {} / {} (heartbeats={}, parse_errors={})",
            self.wire_frames_received,
            self.book_messages_processed,
            self.heartbeats_received,
            self.wire_parse_errors
        ));
        lines.push(format!(
            "  Snapshots / Deltas: {} / {}",
            self.snapshots_applied, self.deltas_applied
        ));
        lines.push(format!(
            "  Quotes emitted:     {} (suppressed={}, non_live_leaks={})",
            self.quotes_emitted, self.quotes_suppressed, self.non_live_quotes_emitted
        ));
        lines.push(format!(
            "  Invalidations:      {} (checksum={}, crossed={}, stale={})",
            self.invalidations, self.checksum_mismatches, self.crossed_books, self.stale_events
        ));
        lines.push(format!(
            "  Auto-resyncs:       triggered={} completed={}",
            self.resyncs_triggered, self.resyncs_completed
        ));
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
        if let Some(frames) = self.captured_frames {
            lines.push(format!(
                "  Captured journal:   {} frames (manifest_sha256={})",
                frames,
                self.manifest_sha256.as_deref().unwrap_or("none")
            ));
        }
        lines.join("\n")
    }
}

/// Errors returned by [`run_live_session`].
#[derive(Debug)]
pub enum LiveError {
    Config(String),
    Book(BookError),
    Wire(KrakenWireError),
    Journal(JournalError),
    WebSocket(String),
    SubscriptionRejected(String),
    ResyncLimitExceeded { limit: u64 },
}

impl fmt::Display for LiveError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Config(msg) => write!(f, "live adapter configuration error: {msg}"),
            Self::Book(err) => write!(f, "live adapter book error: {err}"),
            Self::Wire(err) => write!(f, "live adapter wire error: {err}"),
            Self::Journal(err) => write!(f, "live adapter journal error: {err}"),
            Self::WebSocket(msg) => write!(f, "live adapter WebSocket error: {msg}"),
            Self::SubscriptionRejected(msg) => {
                write!(f, "Kraken subscription rejected: {msg}")
            }
            Self::ResyncLimitExceeded { limit } => {
                write!(f, "live session exceeded automatic resync limit ({limit})")
            }
        }
    }
}

impl Error for LiveError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Book(err) => Some(err),
            Self::Wire(err) => Some(err),
            Self::Journal(err) => Some(err),
            _ => None,
        }
    }
}

impl From<BookError> for LiveError {
    fn from(err: BookError) -> Self {
        Self::Book(err)
    }
}

impl From<KrakenWireError> for LiveError {
    fn from(err: KrakenWireError) -> Self {
        Self::Wire(err)
    }
}

impl From<JournalError> for LiveError {
    fn from(err: JournalError) -> Self {
        Self::Journal(err)
    }
}

/// Monotonic local receipt clock anchored to wall-clock Unix nanoseconds at session start,
/// guaranteeing strictly non-decreasing [`ReceiptTimeNs`] even if system wall clock adjusts.
struct MonotonicReceiptClock {
    base_unix_ns: u64,
    start_instant: Instant,
    last_emitted_ns: u64,
}

impl MonotonicReceiptClock {
    fn new() -> Self {
        let base_unix_ns = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .ok()
            .and_then(|d| u64::try_from(d.as_nanos()).ok())
            .unwrap_or(1_000_000_000);
        Self {
            base_unix_ns,
            start_instant: Instant::now(),
            last_emitted_ns: base_unix_ns,
        }
    }

    fn now(&mut self) -> ReceiptTimeNs {
        let elapsed_ns = u64::try_from(self.start_instant.elapsed().as_nanos()).unwrap_or(u64::MAX);
        let candidate = self.base_unix_ns.saturating_add(elapsed_ns);
        let monotonic = candidate.max(self.last_emitted_ns);
        self.last_emitted_ns = monotonic;
        ReceiptTimeNs::new(monotonic)
    }
}

fn quote_to_summary(seq: u64, quote: &Quote) -> ReplayQuoteSummary {
    ReplayQuoteSummary {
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

/// Runs a read-only public Kraken WebSocket v2 book session with continuous CRC32
/// verification, automatic resync on invalidation, and optional crash-safe `.bgj` capture.
pub async fn run_live_session(config: LiveConfig) -> Result<LiveSessionReport, LiveError> {
    validate_kraken_depth(config.depth)?;
    if config.capture_manifest.is_some() && config.capture_journal.is_none() {
        return Err(LiveError::Config(
            "capture_manifest requires capture_journal to be configured".to_owned(),
        ));
    }

    let engine_cfg = EngineConfig::new(
        config.symbol.clone(),
        Some(config.depth),
        config.max_staleness,
    );
    let mut engine = BookEngine::new(engine_cfg)?;
    let mut clock = MonotonicReceiptClock::new();

    let mut journal = match &config.capture_journal {
        Some(path) => Some(JournalWriter::create_new(path, SyncMode::AlwaysFsync)?),
        None => None,
    };

    let (mut ws_stream, _) = connect_async(&config.url)
        .await
        .map_err(|e| LiveError::WebSocket(format!("connect to {} failed: {e}", config.url)))?;

    // Transition engine Disconnected -> Syncing and persist Connect if capturing.
    let connect_event = EngineEvent::Connect { at: clock.now() };
    if let Some(ref mut jw) = journal {
        jw.append_event(&connect_event)?;
    }
    let _ = engine.process(connect_event);

    let sub_req = kraken_subscribe_request(&config.symbol, config.depth)?;
    let unsub_req = kraken_unsubscribe_request(&config.symbol, config.depth)?;

    ws_stream
        .send(Message::Text(sub_req.clone().into()))
        .await
        .map_err(|e| LiveError::WebSocket(format!("failed to send subscribe request: {e}")))?;

    let mut wire_frames_received: u64 = 0;
    let mut book_messages_processed: u64 = 0;
    let mut heartbeats_received: u64 = 0;
    let mut resyncs_triggered: u64 = 0;
    let mut wire_parse_errors: u64 = 0;
    let mut non_live_quotes_emitted: u64 = 0;
    let mut last_quote: Option<ReplayQuoteSummary> = None;

    let deadline = time::Instant::now() + config.max_duration;
    let tick_period =
        (config.max_staleness / 4).clamp(Duration::from_millis(25), Duration::from_secs(1));
    let mut tick_interval = time::interval(tick_period);
    tick_interval.set_missed_tick_behavior(time::MissedTickBehavior::Skip);
    // Consume immediate initial tick.
    let _ = tick_interval.tick().await;

    loop {
        if let Some(limit) = config.max_book_messages
            && book_messages_processed >= limit
        {
            break;
        }
        if time::Instant::now() >= deadline {
            break;
        }

        tokio::select! {
            biased;
            _ = time::sleep_until(deadline) => {
                break;
            }
            _ = tick_interval.tick() => {
                let tick_ev = EngineEvent::Tick { now: clock.now() };
                if let Some(ref mut jw) = journal {
                    jw.append_event(&tick_ev)?;
                }
                let outcome = engine.process(tick_ev);
                if outcome.emitted_quote.is_some() && !outcome.state.is_live() {
                    non_live_quotes_emitted += 1;
                }
                if matches!(outcome.state, HealthState::Invalidated(_)) {
                    resyncs_triggered += 1;
                    if resyncs_triggered > config.max_resyncs {
                        return Err(LiveError::ResyncLimitExceeded {
                            limit: config.max_resyncs,
                        });
                    }
                    let resync_ev = EngineEvent::RequestResync { at: clock.now() };
                    if let Some(ref mut jw) = journal {
                        jw.append_event(&resync_ev)?;
                    }
                    let _ = engine.process(resync_ev);
                    ws_stream
                        .send(Message::Text(unsub_req.clone().into()))
                        .await
                        .map_err(|e| LiveError::WebSocket(format!("resync unsubscribe failed: {e}")))?;
                    ws_stream
                        .send(Message::Text(sub_req.clone().into()))
                        .await
                        .map_err(|e| LiveError::WebSocket(format!("resync subscribe failed: {e}")))?;
                }
            }
            maybe_frame = ws_stream.next() => {
                let Some(frame_res) = maybe_frame else {
                    let disc_ev = EngineEvent::Disconnect {
                        at: clock.now(),
                        reason: "websocket_eof".to_owned(),
                    };
                    if let Some(ref mut jw) = journal {
                        jw.append_event(&disc_ev)?;
                    }
                    let _ = engine.process(disc_ev);
                    break;
                };

                let msg = frame_res
                    .map_err(|e| LiveError::WebSocket(format!("read error: {e}")))?;
                wire_frames_received += 1;

                match msg {
                    Message::Text(text) => {
                        let receipt = clock.now();
                        match parse_kraken_v2_typed(text.as_str()) {
                            Ok(KrakenBookMessage::Heartbeat) => {
                                heartbeats_received += 1;
                            }
                            Ok(KrakenBookMessage::Status { .. }) | Ok(KrakenBookMessage::Ignored) => {}
                            Ok(KrakenBookMessage::Ack { method, success, error }) => {
                                if !success && method == "subscribe" {
                                    return Err(LiveError::SubscriptionRejected(
                                        error.unwrap_or_else(|| "subscribe failed without message".to_owned()),
                                    ));
                                }
                            }
                            Ok(KrakenBookMessage::Snapshot(payload)) => {
                                book_messages_processed += 1;
                                let ev = payload.into_engine_event(true, receipt);
                                if let Some(ref mut jw) = journal {
                                    jw.append_event(&ev)?;
                                }
                                let outcome = engine.process(ev);
                                if let Some(ref q) = outcome.emitted_quote {
                                    if outcome.state.is_live() {
                                        last_quote = Some(quote_to_summary(outcome.seq, q));
                                    } else {
                                        non_live_quotes_emitted += 1;
                                    }
                                }
                                if matches!(outcome.state, HealthState::Invalidated(_)) {
                                    resyncs_triggered += 1;
                                    if resyncs_triggered > config.max_resyncs {
                                        return Err(LiveError::ResyncLimitExceeded {
                                            limit: config.max_resyncs,
                                        });
                                    }
                                    let resync_ev = EngineEvent::RequestResync { at: clock.now() };
                                    if let Some(ref mut jw) = journal {
                                        jw.append_event(&resync_ev)?;
                                    }
                                    let _ = engine.process(resync_ev);
                                    ws_stream
                                        .send(Message::Text(unsub_req.clone().into()))
                                        .await
                                        .map_err(|e| LiveError::WebSocket(format!("resync unsubscribe failed: {e}")))?;
                                    ws_stream
                                        .send(Message::Text(sub_req.clone().into()))
                                        .await
                                        .map_err(|e| LiveError::WebSocket(format!("resync subscribe failed: {e}")))?;
                                }
                            }
                            Ok(KrakenBookMessage::Update(payload)) => {
                                book_messages_processed += 1;
                                let ev = payload.into_engine_event(false, receipt);
                                if let Some(ref mut jw) = journal {
                                    jw.append_event(&ev)?;
                                }
                                let outcome = engine.process(ev);
                                if let Some(ref q) = outcome.emitted_quote {
                                    if outcome.state.is_live() {
                                        last_quote = Some(quote_to_summary(outcome.seq, q));
                                    } else {
                                        non_live_quotes_emitted += 1;
                                    }
                                }
                                if matches!(outcome.state, HealthState::Invalidated(_)) {
                                    resyncs_triggered += 1;
                                    if resyncs_triggered > config.max_resyncs {
                                        return Err(LiveError::ResyncLimitExceeded {
                                            limit: config.max_resyncs,
                                        });
                                    }
                                    let resync_ev = EngineEvent::RequestResync { at: clock.now() };
                                    if let Some(ref mut jw) = journal {
                                        jw.append_event(&resync_ev)?;
                                    }
                                    let _ = engine.process(resync_ev);
                                    ws_stream
                                        .send(Message::Text(unsub_req.clone().into()))
                                        .await
                                        .map_err(|e| LiveError::WebSocket(format!("resync unsubscribe failed: {e}")))?;
                                    ws_stream
                                        .send(Message::Text(sub_req.clone().into()))
                                        .await
                                        .map_err(|e| LiveError::WebSocket(format!("resync subscribe failed: {e}")))?;
                                }
                            }
                            Err(_) => {
                                wire_parse_errors += 1;
                            }
                        }
                    }
                    Message::Ping(payload) => {
                        let _ = ws_stream.send(Message::Pong(payload)).await;
                    }
                    Message::Close(_) => {
                        let disc_ev = EngineEvent::Disconnect {
                            at: clock.now(),
                            reason: "websocket_close".to_owned(),
                        };
                        if let Some(ref mut jw) = journal {
                            jw.append_event(&disc_ev)?;
                        }
                        let _ = engine.process(disc_ev);
                        break;
                    }
                    Message::Pong(_) | Message::Binary(_) | Message::Frame(_) => {}
                }
            }
        }
    }

    let _ = ws_stream.close(None).await;

    let captured_frames = if let Some(mut jw) = journal {
        jw.flush_and_sync()?;
        let frames = jw.next_seq();
        drop(jw);
        Some(frames)
    } else {
        None
    };

    let manifest_sha256 = match (&config.capture_journal, &config.capture_manifest) {
        (Some(jpath), Some(mpath)) => {
            let manifest =
                SessionManifest::from_journal(jpath, &config.symbol, Some(config.depth))?;
            manifest.write_to(mpath)?;
            Some(manifest.journal_sha256)
        }
        _ => None,
    };

    let stats = engine.stats();
    Ok(LiveSessionReport {
        engine_version: VERSION.to_owned(),
        url: config.url,
        symbol: config.symbol.as_str().to_owned(),
        depth: config.depth,
        final_state: engine.state().to_string(),
        wire_frames_received,
        book_messages_processed,
        snapshots_applied: stats.snapshots_applied,
        deltas_applied: stats.deltas_applied,
        heartbeats_received,
        quotes_emitted: stats.quotes_emitted,
        quotes_suppressed: stats.quotes_suppressed,
        non_live_quotes_emitted,
        invalidations: stats.invalidations,
        checksum_mismatches: stats.checksum_mismatches,
        crossed_books: stats.crossed_books,
        stale_events: stats.stale_events,
        resyncs_triggered,
        resyncs_completed: stats.resyncs_completed,
        wire_parse_errors,
        last_quote,
        captured_frames,
        manifest_sha256,
    })
}
