use std::fmt;
use std::time::Duration;

use crate::book::{Level, OrderBook, Price, Symbol};
use crate::checksum::verify_kraken_crc32;
use crate::decimal::Decimal;
use crate::error::BookError;
use crate::time::{EventTimestamps, ReceiptTimeNs};

/// Explicit operational health state of a [`BookEngine`] instance.
///
/// Only [`HealthState::Live`] is permitted to emit quotes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HealthState {
    Disconnected,
    Syncing,
    Live,
    Invalidated(InvalidationReason),
    Resyncing,
}

impl HealthState {
    /// Returns `true` strictly when the engine is [`HealthState::Live`].
    #[must_use]
    pub const fn is_live(&self) -> bool {
        matches!(self, Self::Live)
    }

    /// Returns `true` when the engine is [`HealthState::Invalidated`].
    #[must_use]
    pub const fn is_invalidated(&self) -> bool {
        matches!(self, Self::Invalidated(_))
    }

    /// Short canonical state label for logs and reports.
    #[must_use]
    pub const fn label(&self) -> &'static str {
        match self {
            Self::Disconnected => "Disconnected",
            Self::Syncing => "Syncing",
            Self::Live => "Live",
            Self::Invalidated(_) => "Invalidated",
            Self::Resyncing => "Resyncing",
        }
    }
}

impl fmt::Display for HealthState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Invalidated(reason) => write!(f, "Invalidated({reason})"),
            _ => f.write_str(self.label()),
        }
    }
}

/// Specific integrity violation that transitioned the book into [`HealthState::Invalidated`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum InvalidationReason {
    ChecksumMismatch {
        expected: u32,
        actual: u32,
    },
    CrossedBook {
        best_bid: Price,
        best_ask: Price,
    },
    StaleFeed {
        elapsed_ns: u64,
        limit_ns: u64,
    },
    SymbolMismatch {
        expected: Symbol,
        actual: Symbol,
    },
    InvalidSnapshot {
        detail: String,
    },
    NonMonotonicReceiptTime {
        previous: ReceiptTimeNs,
        current: ReceiptTimeNs,
    },
}

impl fmt::Display for InvalidationReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ChecksumMismatch { expected, actual } => {
                write!(f, "checksum_mismatch(expected={expected}, actual={actual})")
            }
            Self::CrossedBook { best_bid, best_ask } => {
                write!(f, "crossed_book(bid={best_bid}, ask={best_ask})")
            }
            Self::StaleFeed {
                elapsed_ns,
                limit_ns,
            } => {
                write!(
                    f,
                    "stale_feed(elapsed_ns={elapsed_ns}, limit_ns={limit_ns})"
                )
            }
            Self::SymbolMismatch { expected, actual } => {
                write!(f, "symbol_mismatch(expected={expected}, actual={actual})")
            }
            Self::InvalidSnapshot { detail } => write!(f, "invalid_snapshot({detail})"),
            Self::NonMonotonicReceiptTime { previous, current } => write!(
                f,
                "non_monotonic_receipt_time(previous={previous}, current={current})"
            ),
        }
    }
}

/// Deterministic input events fed into [`BookEngine::process`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EngineEvent {
    Connect {
        at: ReceiptTimeNs,
    },
    Disconnect {
        at: ReceiptTimeNs,
        reason: String,
    },
    RequestResync {
        at: ReceiptTimeNs,
    },
    Snapshot {
        symbol: Symbol,
        timestamps: EventTimestamps,
        bids: Vec<Level>,
        asks: Vec<Level>,
        checksum: u32,
    },
    Delta {
        symbol: Symbol,
        timestamps: EventTimestamps,
        bids: Vec<Level>,
        asks: Vec<Level>,
        checksum: u32,
    },
    Tick {
        now: ReceiptTimeNs,
    },
}

impl EngineEvent {
    /// Returns the local receipt timestamp associated with this event.
    #[must_use]
    pub const fn receipt_time(&self) -> ReceiptTimeNs {
        match self {
            Self::Connect { at }
            | Self::Disconnect { at, .. }
            | Self::RequestResync { at }
            | Self::Tick { now: at } => *at,
            Self::Snapshot { timestamps, .. } | Self::Delta { timestamps, .. } => {
                timestamps.receipt
            }
        }
    }

    /// Short canonical event name for deterministic traces and logs.
    #[must_use]
    pub const fn kind(&self) -> &'static str {
        match self {
            Self::Connect { .. } => "Connect",
            Self::Disconnect { .. } => "Disconnect",
            Self::RequestResync { .. } => "RequestResync",
            Self::Snapshot { .. } => "Snapshot",
            Self::Delta { .. } => "Delta",
            Self::Tick { .. } => "Tick",
        }
    }
}

/// Gated top-of-book quote emitted strictly when [`BookEngine`] is [`HealthState::Live`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Quote {
    pub symbol: Symbol,
    pub timestamps: EventTimestamps,
    pub best_bid: Option<Level>,
    pub best_ask: Option<Level>,
    pub spread: Option<Decimal>,
    pub bid_depth: usize,
    pub ask_depth: usize,
    pub checksum: u32,
}

/// Recorded state transition for auditability and deterministic replay digests.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StateTransition {
    pub seq: u64,
    pub at: ReceiptTimeNs,
    pub from: HealthState,
    pub to: HealthState,
    pub cause: String,
}

/// Outcome of processing one [`EngineEvent`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StepOutcome {
    pub seq: u64,
    pub state: HealthState,
    pub transition: Option<StateTransition>,
    pub emitted_quote: Option<Quote>,
    pub suppressed: bool,
}

/// Cumulative counters maintained by [`BookEngine`].
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct EngineStats {
    pub events_processed: u64,
    pub snapshots_applied: u64,
    pub deltas_applied: u64,
    pub quotes_emitted: u64,
    pub quotes_suppressed: u64,
    pub invalidations: u64,
    pub resyncs_completed: u64,
    pub checksum_mismatches: u64,
    pub crossed_books: u64,
    pub stale_events: u64,
}

/// Configuration for [`BookEngine`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EngineConfig {
    pub symbol: Symbol,
    pub max_depth: Option<usize>,
    pub max_staleness: Duration,
}

impl EngineConfig {
    /// Creates an engine configuration with a bounded depth and staleness threshold.
    #[must_use]
    pub const fn new(symbol: Symbol, max_depth: Option<usize>, max_staleness: Duration) -> Self {
        Self {
            symbol,
            max_depth,
            max_staleness,
        }
    }
}

/// Pure synchronous, deterministic L2 book integrity state machine.
///
/// Safety invariants:
/// - `StepOutcome.emitted_quote` is `Some(_)` **only** when the resulting state is
///   [`HealthState::Live`].
/// - [`BookEngine::current_quote`] returns `Some(_)` **only** while [`HealthState::Live`].
/// - On any invalidation or disconnect, internal book levels and cached quote state
///   are cleared immediately so untrustworthy book data cannot leak downstream.
/// - A monotonic `high_water_receipt` prevents backwards ticks from bypassing staleness
///   and prevents stale historical snapshots from being accepted after a resync request.
#[derive(Debug, Clone)]
pub struct BookEngine {
    config: EngineConfig,
    book: OrderBook,
    state: HealthState,
    /// Receipt timestamp of the last verified market update (`Snapshot` or `Delta`),
    /// used strictly to evaluate feed staleness while `Live`.
    last_valid_receipt: Option<ReceiptTimeNs>,
    /// Monotonic receipt-time high-water mark for the active connection session.
    /// Rejects backwards ticks and snapshots predating `Connect`/`RequestResync`.
    high_water_receipt: Option<ReceiptTimeNs>,
    last_quote: Option<Quote>,
    stats: EngineStats,
    transitions: Vec<StateTransition>,
}

impl BookEngine {
    /// Constructs a new [`BookEngine`] starting in [`HealthState::Disconnected`].
    pub fn new(config: EngineConfig) -> Result<Self, BookError> {
        let book = OrderBook::new(config.symbol.clone(), config.max_depth)?;
        Ok(Self {
            config,
            book,
            state: HealthState::Disconnected,
            last_valid_receipt: None,
            high_water_receipt: None,
            last_quote: None,
            stats: EngineStats::default(),
            transitions: Vec::new(),
        })
    }

    /// Current health state.
    #[must_use]
    pub fn state(&self) -> &HealthState {
        &self.state
    }

    /// Engine configuration.
    #[must_use]
    pub fn config(&self) -> &EngineConfig {
        &self.config
    }

    /// Reference to the underlying [`OrderBook`].
    #[must_use]
    pub fn book(&self) -> &OrderBook {
        &self.book
    }

    /// Returns the latest verified quote strictly when the engine is [`HealthState::Live`].
    #[must_use]
    pub fn current_quote(&self) -> Option<&Quote> {
        if self.state.is_live() {
            self.last_quote.as_ref()
        } else {
            None
        }
    }

    /// Cumulative engine statistics.
    #[must_use]
    pub fn stats(&self) -> &EngineStats {
        &self.stats
    }

    /// Chronological list of all state transitions observed so far.
    #[must_use]
    pub fn transitions(&self) -> &[StateTransition] {
        &self.transitions
    }

    /// Processes a single deterministic [`EngineEvent`] and returns the gated [`StepOutcome`].
    pub fn process(&mut self, event: EngineEvent) -> StepOutcome {
        let seq = self.stats.events_processed;
        self.stats.events_processed += 1;

        let mut transition: Option<StateTransition> = None;
        let mut emitted_quote: Option<Quote> = None;
        let mut suppressed = false;

        match event {
            EngineEvent::Connect { at } => {
                if self.state == HealthState::Disconnected {
                    self.reset_book_state();
                    self.last_valid_receipt = None;
                    self.high_water_receipt = Some(at);
                    transition = Some(self.transition_to(seq, at, HealthState::Syncing, "connect"));
                }
            }
            EngineEvent::Disconnect { at, reason } => {
                self.reset_book_state();
                self.last_valid_receipt = None;
                self.high_water_receipt = None;
                if self.state != HealthState::Disconnected {
                    transition = Some(self.transition_to(
                        seq,
                        at,
                        HealthState::Disconnected,
                        format!("disconnect:{reason}"),
                    ));
                }
            }
            EngineEvent::RequestResync { at } => {
                if self.state != HealthState::Disconnected {
                    self.advance_high_water(at);
                }
                if matches!(
                    self.state,
                    HealthState::Invalidated(_) | HealthState::Live | HealthState::Syncing
                ) {
                    self.reset_book_state();
                    transition =
                        Some(self.transition_to(seq, at, HealthState::Resyncing, "request_resync"));
                }
            }
            EngineEvent::Tick { now } => {
                if self.state.is_live() {
                    if let Err(reason) = self.check_monotonic_receipt(now) {
                        transition = Some(self.invalidate(seq, now, reason));
                    } else {
                        self.advance_high_water(now);
                        if let Some(reason) = self.check_staleness(now) {
                            transition = Some(self.invalidate(seq, now, reason));
                        }
                    }
                } else if self.state != HealthState::Disconnected {
                    self.advance_high_water(now);
                }
            }
            EngineEvent::Snapshot {
                symbol,
                timestamps,
                bids,
                asks,
                checksum,
            } => match self.state {
                HealthState::Syncing | HealthState::Resyncing | HealthState::Live => {
                    let was_resyncing = self.state == HealthState::Resyncing;
                    match self.apply_and_verify_snapshot(&symbol, timestamps, bids, asks, checksum)
                    {
                        Ok(quote) => {
                            self.stats.snapshots_applied += 1;
                            if was_resyncing {
                                self.stats.resyncs_completed += 1;
                            }
                            if !self.state.is_live() {
                                let cause = if was_resyncing {
                                    "resync_snapshot_verified"
                                } else {
                                    "initial_snapshot_verified"
                                };
                                transition = Some(self.transition_to(
                                    seq,
                                    timestamps.receipt,
                                    HealthState::Live,
                                    cause,
                                ));
                            }
                            self.last_valid_receipt = Some(timestamps.receipt);
                            self.advance_high_water(timestamps.receipt);
                            self.last_quote = Some(quote.clone());
                            self.stats.quotes_emitted += 1;
                            emitted_quote = Some(quote);
                        }
                        Err(reason) => {
                            self.advance_high_water(timestamps.receipt);
                            transition = Some(self.invalidate(seq, timestamps.receipt, reason));
                            self.stats.quotes_suppressed += 1;
                            suppressed = true;
                        }
                    }
                }
                HealthState::Disconnected | HealthState::Invalidated(_) => {
                    if self.state != HealthState::Disconnected {
                        self.advance_high_water(timestamps.receipt);
                    }
                    self.stats.quotes_suppressed += 1;
                    suppressed = true;
                }
            },
            EngineEvent::Delta {
                symbol,
                timestamps,
                bids,
                asks,
                checksum,
            } => {
                if self.state.is_live() {
                    match self.apply_and_verify_delta(&symbol, timestamps, bids, asks, checksum) {
                        Ok(quote) => {
                            self.stats.deltas_applied += 1;
                            self.last_valid_receipt = Some(timestamps.receipt);
                            self.advance_high_water(timestamps.receipt);
                            self.last_quote = Some(quote.clone());
                            self.stats.quotes_emitted += 1;
                            emitted_quote = Some(quote);
                        }
                        Err(reason) => {
                            self.advance_high_water(timestamps.receipt);
                            transition = Some(self.invalidate(seq, timestamps.receipt, reason));
                            self.stats.quotes_suppressed += 1;
                            suppressed = true;
                        }
                    }
                } else {
                    if self.state != HealthState::Disconnected {
                        self.advance_high_water(timestamps.receipt);
                    }
                    self.stats.quotes_suppressed += 1;
                    suppressed = true;
                }
            }
        }

        // Enforce the core safety invariant unconditionally before returning.
        if !self.state.is_live() {
            emitted_quote = None;
            self.last_quote = None;
        }

        StepOutcome {
            seq,
            state: self.state.clone(),
            transition,
            emitted_quote,
            suppressed,
        }
    }

    fn apply_and_verify_snapshot(
        &mut self,
        symbol: &Symbol,
        timestamps: EventTimestamps,
        bids: Vec<Level>,
        asks: Vec<Level>,
        checksum: u32,
    ) -> Result<Quote, InvalidationReason> {
        if *symbol != self.config.symbol {
            return Err(InvalidationReason::SymbolMismatch {
                expected: self.config.symbol.clone(),
                actual: symbol.clone(),
            });
        }

        // Always enforce receipt-time monotonicity against the session high-water mark
        // so stale snapshots predating a Tick or RequestResync cannot masquerade as fresh.
        self.check_monotonic_receipt(timestamps.receipt)?;

        self.book.apply_snapshot(bids, asks).map_err(|err| {
            InvalidationReason::InvalidSnapshot {
                detail: err.to_string(),
            }
        })?;

        self.verify_book_invariants(timestamps, checksum)
    }

    fn apply_and_verify_delta(
        &mut self,
        symbol: &Symbol,
        timestamps: EventTimestamps,
        bids: Vec<Level>,
        asks: Vec<Level>,
        checksum: u32,
    ) -> Result<Quote, InvalidationReason> {
        if *symbol != self.config.symbol {
            return Err(InvalidationReason::SymbolMismatch {
                expected: self.config.symbol.clone(),
                actual: symbol.clone(),
            });
        }

        self.check_monotonic_receipt(timestamps.receipt)?;

        if let Some(stale) = self.check_staleness(timestamps.receipt) {
            return Err(stale);
        }

        self.book.apply_delta(bids, asks);
        self.verify_book_invariants(timestamps, checksum)
    }

    fn verify_book_invariants(
        &self,
        timestamps: EventTimestamps,
        checksum: u32,
    ) -> Result<Quote, InvalidationReason> {
        if let Err(mismatch) = verify_kraken_crc32(&self.book, checksum) {
            return Err(InvalidationReason::ChecksumMismatch {
                expected: mismatch.expected,
                actual: mismatch.actual,
            });
        }

        if self.book.is_crossed() {
            let best_bid = self
                .book
                .best_bid()
                .expect("crossed book always has a best bid")
                .price;
            let best_ask = self
                .book
                .best_ask()
                .expect("crossed book always has a best ask")
                .price;
            return Err(InvalidationReason::CrossedBook { best_bid, best_ask });
        }

        Ok(Quote {
            symbol: self.config.symbol.clone(),
            timestamps,
            best_bid: self.book.best_bid().copied(),
            best_ask: self.book.best_ask().copied(),
            spread: self.book.spread(),
            bid_depth: self.book.bid_depth(),
            ask_depth: self.book.ask_depth(),
            checksum,
        })
    }

    fn advance_high_water(&mut self, at: ReceiptTimeNs) {
        self.high_water_receipt = Some(match self.high_water_receipt {
            Some(prev) => prev.max(at),
            None => at,
        });
    }

    fn check_monotonic_receipt(&self, current: ReceiptTimeNs) -> Result<(), InvalidationReason> {
        if let Some(previous) = self.high_water_receipt
            && current < previous
        {
            return Err(InvalidationReason::NonMonotonicReceiptTime { previous, current });
        }
        Ok(())
    }

    fn check_staleness(&self, now: ReceiptTimeNs) -> Option<InvalidationReason> {
        let last = self.last_valid_receipt?;
        let elapsed = now.checked_duration_since(last)?;
        if elapsed > self.config.max_staleness {
            let elapsed_ns = u64::try_from(elapsed.as_nanos()).unwrap_or(u64::MAX);
            let limit_ns = u64::try_from(self.config.max_staleness.as_nanos()).unwrap_or(u64::MAX);
            Some(InvalidationReason::StaleFeed {
                elapsed_ns,
                limit_ns,
            })
        } else {
            None
        }
    }

    fn invalidate(
        &mut self,
        seq: u64,
        at: ReceiptTimeNs,
        reason: InvalidationReason,
    ) -> StateTransition {
        self.reset_book_state();
        self.stats.invalidations += 1;
        match reason {
            InvalidationReason::ChecksumMismatch { .. } => self.stats.checksum_mismatches += 1,
            InvalidationReason::CrossedBook { .. } => self.stats.crossed_books += 1,
            InvalidationReason::StaleFeed { .. } => self.stats.stale_events += 1,
            _ => {}
        }
        let cause = reason.to_string();
        self.transition_to(seq, at, HealthState::Invalidated(reason), cause)
    }

    fn transition_to(
        &mut self,
        seq: u64,
        at: ReceiptTimeNs,
        to: HealthState,
        cause: impl Into<String>,
    ) -> StateTransition {
        let from = std::mem::replace(&mut self.state, to.clone());
        let record = StateTransition {
            seq,
            at,
            from,
            to,
            cause: cause.into(),
        };
        self.transitions.push(record.clone());
        record
    }

    fn reset_book_state(&mut self) {
        self.book.clear();
        self.last_quote = None;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::checksum::kraken_crc32;
    use crate::time::ExchangeTimeNs;

    fn sym(raw: &str) -> Symbol {
        Symbol::parse(raw).unwrap()
    }

    fn lvl(price: &str, qty: &str) -> Level {
        Level::parse(price, qty).unwrap()
    }

    fn ts(ms: u64) -> EventTimestamps {
        let ns = ms * 1_000_000;
        EventTimestamps::new(ExchangeTimeNs::new(ns), ReceiptTimeNs::new(ns + 100_000))
    }

    fn crc_for(bids: &[Level], asks: &[Level], depth: Option<usize>) -> u32 {
        let mut b = OrderBook::new(sym("BTC/USD"), depth).unwrap();
        b.apply_snapshot(bids.iter().copied(), asks.iter().copied())
            .unwrap();
        kraken_crc32(&b)
    }

    fn make_engine() -> BookEngine {
        BookEngine::new(EngineConfig::new(
            sym("BTC/USD"),
            Some(10),
            Duration::from_secs(5),
        ))
        .unwrap()
    }

    #[test]
    fn full_lifecycle_disconnected_syncing_live_invalidated_resyncing_live() {
        let mut engine = make_engine();
        assert_eq!(*engine.state(), HealthState::Disconnected);
        assert!(engine.current_quote().is_none());

        // Market data while Disconnected is suppressed and never emits quotes.
        let bids = vec![lvl("95000.10", "1.00")];
        let asks = vec![lvl("95000.20", "2.00")];
        let snap_crc = crc_for(&bids, &asks, Some(10));
        let dropped = engine.process(EngineEvent::Snapshot {
            symbol: sym("BTC/USD"),
            timestamps: ts(100),
            bids: bids.clone(),
            asks: asks.clone(),
            checksum: snap_crc,
        });
        assert!(dropped.emitted_quote.is_none());
        assert!(dropped.suppressed);
        assert_eq!(dropped.state, HealthState::Disconnected);

        // Connect -> Syncing.
        let conn = engine.process(EngineEvent::Connect {
            at: ReceiptTimeNs::new(200_000_000),
        });
        assert_eq!(conn.state, HealthState::Syncing);
        assert!(conn.emitted_quote.is_none());

        // Delta while Syncing (before snapshot) is suppressed.
        let pre_delta = engine.process(EngineEvent::Delta {
            symbol: sym("BTC/USD"),
            timestamps: ts(250),
            bids: vec![lvl("95000.15", "0.50")],
            asks: vec![],
            checksum: 0,
        });
        assert_eq!(pre_delta.state, HealthState::Syncing);
        assert!(pre_delta.emitted_quote.is_none());
        assert!(pre_delta.suppressed);

        // Valid Snapshot -> Live + emits verified Quote.
        let live = engine.process(EngineEvent::Snapshot {
            symbol: sym("BTC/USD"),
            timestamps: ts(300),
            bids: bids.clone(),
            asks: asks.clone(),
            checksum: snap_crc,
        });
        assert_eq!(live.state, HealthState::Live);
        let quote = live.emitted_quote.expect("Live snapshot must emit quote");
        assert_eq!(quote.best_bid.unwrap().price.to_string(), "95000.10");
        assert_eq!(quote.best_ask.unwrap().price.to_string(), "95000.20");
        assert_eq!(quote.spread.unwrap().to_string(), "0.10");
        assert!(engine.current_quote().is_some());

        // Corrupted checksum on Delta -> Invalidated + ZERO output emitted.
        let bad = engine.process(EngineEvent::Delta {
            symbol: sym("BTC/USD"),
            timestamps: ts(400),
            bids: vec![lvl("95000.15", "1.50")],
            asks: vec![],
            checksum: 0xDEAD_BEEF,
        });
        assert!(bad.state.is_invalidated());
        assert!(bad.emitted_quote.is_none());
        assert!(bad.suppressed);
        assert!(engine.current_quote().is_none());
        assert!(engine.book().is_empty());

        // Even a valid Snapshot or Delta while Invalidated MUST NOT emit quotes until RequestResync.
        let suppressed_snap = engine.process(EngineEvent::Snapshot {
            symbol: sym("BTC/USD"),
            timestamps: ts(500),
            bids: bids.clone(),
            asks: asks.clone(),
            checksum: snap_crc,
        });
        assert!(suppressed_snap.state.is_invalidated());
        assert!(suppressed_snap.emitted_quote.is_none());
        assert!(suppressed_snap.suppressed);
        assert!(engine.current_quote().is_none());

        // RequestResync -> Resyncing (still emits no quote).
        let resync = engine.process(EngineEvent::RequestResync {
            at: ReceiptTimeNs::new(600_000_000),
        });
        assert_eq!(resync.state, HealthState::Resyncing);
        assert!(resync.emitted_quote.is_none());
        assert!(engine.current_quote().is_none());

        // Valid Snapshot during Resyncing -> Live + emits fresh Quote.
        let recovered = engine.process(EngineEvent::Snapshot {
            symbol: sym("BTC/USD"),
            timestamps: ts(700),
            bids,
            asks,
            checksum: snap_crc,
        });
        assert_eq!(recovered.state, HealthState::Live);
        assert!(recovered.emitted_quote.is_some());
        assert_eq!(engine.stats().resyncs_completed, 1);
        assert_eq!(engine.stats().checksum_mismatches, 1);
        assert_eq!(engine.stats().invalidations, 1);
    }

    #[test]
    fn crossed_book_guard_invalidates_even_when_crc32_matches() {
        let mut engine = make_engine();
        engine.process(EngineEvent::Connect {
            at: ReceiptTimeNs::new(100),
        });

        let bids = vec![lvl("95000.20", "1.00")];
        let asks = vec![lvl("95000.20", "2.00")]; // locked == crossed!
        let valid_crc = crc_for(&bids, &asks, Some(10));

        let out = engine.process(EngineEvent::Snapshot {
            symbol: sym("BTC/USD"),
            timestamps: ts(10),
            bids,
            asks,
            checksum: valid_crc,
        });
        assert_eq!(
            out.state,
            HealthState::Invalidated(InvalidationReason::CrossedBook {
                best_bid: Price::parse("95000.20").unwrap(),
                best_ask: Price::parse("95000.20").unwrap(),
            })
        );
        assert!(out.emitted_quote.is_none());
        assert!(engine.current_quote().is_none());
        assert_eq!(engine.stats().crossed_books, 1);
    }

    #[test]
    fn staleness_guard_invalidates_on_tick_and_on_late_delta_and_recovers_cleanly() {
        let mut engine = make_engine(); // max_staleness = 5s
        engine.process(EngineEvent::Connect {
            at: ReceiptTimeNs::new(0),
        });

        let bids = vec![lvl("100.00", "1.0")];
        let asks = vec![lvl("101.00", "1.0")];
        let crc = crc_for(&bids, &asks, Some(10));

        assert!(
            engine
                .process(EngineEvent::Snapshot {
                    symbol: sym("BTC/USD"),
                    timestamps: ts(1_000), // t = 1s
                    bids: bids.clone(),
                    asks: asks.clone(),
                    checksum: crc,
                })
                .state
                .is_live()
        );

        // Tick at t = 5s (elapsed = 4s <= 5s): still Live.
        let ok_tick = engine.process(EngineEvent::Tick {
            now: ReceiptTimeNs::new(5_000_000_000),
        });
        assert_eq!(ok_tick.state, HealthState::Live);

        // Tick at t = 7s (elapsed ~ 6s > 5s): transitions to Invalidated(StaleFeed).
        let stale_tick = engine.process(EngineEvent::Tick {
            now: ReceiptTimeNs::new(7_000_000_000),
        });
        assert!(matches!(
            stale_tick.state,
            HealthState::Invalidated(InvalidationReason::StaleFeed { .. })
        ));
        assert!(stale_tick.emitted_quote.is_none());
        assert!(engine.current_quote().is_none());
        assert_eq!(engine.stats().stale_events, 1);

        // RequestResync at t = 7.5s, then a stale historical snapshot timestamped 1s MUST be rejected!
        engine.process(EngineEvent::RequestResync {
            at: ReceiptTimeNs::new(7_500_000_000),
        });
        let stale_resync_snap = engine.process(EngineEvent::Snapshot {
            symbol: sym("BTC/USD"),
            timestamps: ts(1_000),
            bids: bids.clone(),
            asks: asks.clone(),
            checksum: crc,
        });
        assert!(matches!(
            stale_resync_snap.state,
            HealthState::Invalidated(InvalidationReason::NonMonotonicReceiptTime { .. })
        ));
        assert!(stale_resync_snap.emitted_quote.is_none());
        assert!(engine.current_quote().is_none());

        // RequestResync at t = 7.6s + genuinely fresh Snapshot at t = 8s succeeds!
        engine.process(EngineEvent::RequestResync {
            at: ReceiptTimeNs::new(7_600_000_000),
        });
        let recovered = engine.process(EngineEvent::Snapshot {
            symbol: sym("BTC/USD"),
            timestamps: ts(8_000),
            bids: bids.clone(),
            asks: asks.clone(),
            checksum: crc,
        });
        assert_eq!(recovered.state, HealthState::Live);
        assert!(recovered.emitted_quote.is_some());

        // Silent gap > 5s followed directly by a Delta without an intermediate Tick ALSO invalidates.
        let late_delta = engine.process(EngineEvent::Delta {
            symbol: sym("BTC/USD"),
            timestamps: ts(20_000), // 12s after t=8s
            bids: vec![lvl("100.00", "2.0")],
            asks: vec![],
            checksum: crc_for(&[lvl("100.00", "2.0")], &asks, Some(10)),
        });
        assert!(matches!(
            late_delta.state,
            HealthState::Invalidated(InvalidationReason::StaleFeed { .. })
        ));
        assert!(late_delta.emitted_quote.is_none());
        assert_eq!(engine.stats().stale_events, 2);
    }

    #[test]
    fn backwards_tick_invalidates_instead_of_bypassing_staleness_guard() {
        let mut engine = make_engine();
        engine.process(EngineEvent::Connect {
            at: ReceiptTimeNs::new(0),
        });

        let bids = vec![lvl("100.00", "1.0")];
        let asks = vec![lvl("101.00", "1.0")];
        let crc = crc_for(&bids, &asks, Some(10));

        assert!(
            engine
                .process(EngineEvent::Snapshot {
                    symbol: sym("BTC/USD"),
                    timestamps: ts(2_000),
                    bids,
                    asks,
                    checksum: crc,
                })
                .state
                .is_live()
        );

        let backwards_tick = engine.process(EngineEvent::Tick {
            now: ReceiptTimeNs::new(1_000_000_000),
        });
        assert!(matches!(
            backwards_tick.state,
            HealthState::Invalidated(InvalidationReason::NonMonotonicReceiptTime { .. })
        ));
        assert!(backwards_tick.emitted_quote.is_none());
        assert!(engine.current_quote().is_none());
    }

    #[test]
    fn repeated_resync_requests_advance_high_water_and_reject_older_snapshot() {
        let mut engine = make_engine();
        engine.process(EngineEvent::Connect {
            at: ReceiptTimeNs::new(50_000_000),
        });
        engine.process(EngineEvent::RequestResync {
            at: ReceiptTimeNs::new(100_000_000),
        });
        // Repeated resync request while already Resyncing must advance high-water mark to 200ms.
        let repeat = engine.process(EngineEvent::RequestResync {
            at: ReceiptTimeNs::new(200_000_000),
        });
        assert_eq!(repeat.state, HealthState::Resyncing);
        assert!(repeat.transition.is_none());

        let bids = vec![lvl("100.00", "1.0")];
        let asks = vec![lvl("101.00", "1.0")];
        let crc = crc_for(&bids, &asks, Some(10));

        // Snapshot at 150ms predates the 200ms resync request and MUST be rejected.
        let stale = engine.process(EngineEvent::Snapshot {
            symbol: sym("BTC/USD"),
            timestamps: ts(150),
            bids,
            asks,
            checksum: crc,
        });
        assert!(matches!(
            stale.state,
            HealthState::Invalidated(InvalidationReason::NonMonotonicReceiptTime { .. })
        ));
        assert!(stale.emitted_quote.is_none());
        assert!(engine.current_quote().is_none());
    }

    #[test]
    fn symbol_mismatch_and_non_monotonic_receipt_time_invalidate_without_emitting() {
        let mut engine = make_engine();
        engine.process(EngineEvent::Connect {
            at: ReceiptTimeNs::new(0),
        });

        let bids = vec![lvl("100.00", "1.0")];
        let asks = vec![lvl("101.00", "1.0")];
        let crc = crc_for(&bids, &asks, Some(10));

        engine.process(EngineEvent::Snapshot {
            symbol: sym("BTC/USD"),
            timestamps: ts(1_000),
            bids: bids.clone(),
            asks: asks.clone(),
            checksum: crc,
        });

        let wrong_sym = engine.process(EngineEvent::Delta {
            symbol: sym("ETH/USD"),
            timestamps: ts(1_100),
            bids: vec![],
            asks: vec![],
            checksum: crc,
        });
        assert_eq!(
            wrong_sym.state,
            HealthState::Invalidated(InvalidationReason::SymbolMismatch {
                expected: sym("BTC/USD"),
                actual: sym("ETH/USD"),
            })
        );
        assert!(wrong_sym.emitted_quote.is_none());

        // Resync back to Live at t = 2s.
        engine.process(EngineEvent::RequestResync {
            at: ReceiptTimeNs::new(1_500_000_000),
        });
        engine.process(EngineEvent::Snapshot {
            symbol: sym("BTC/USD"),
            timestamps: ts(2_000),
            bids,
            asks,
            checksum: crc,
        });

        // Delta with receipt timestamp earlier than t = 2s invalidates.
        let backwards = engine.process(EngineEvent::Delta {
            symbol: sym("BTC/USD"),
            timestamps: ts(1_900),
            bids: vec![],
            asks: vec![],
            checksum: crc,
        });
        assert!(matches!(
            backwards.state,
            HealthState::Invalidated(InvalidationReason::NonMonotonicReceiptTime { .. })
        ));
        assert!(backwards.emitted_quote.is_none());
    }
}
