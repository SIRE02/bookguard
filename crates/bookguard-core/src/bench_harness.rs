use std::error::Error;
use std::fmt;
use std::hint::black_box;
use std::mem::size_of;
use std::time::Instant;

use serde::{Deserialize, Serialize};

use crate::VERSION;
use crate::book::{Level, OrderBook, Price, Quantity, Symbol};
use crate::checksum::kraken_crc32;
use crate::decimal::Decimal;
use crate::error::BookError;
use crate::fast_book::CompactOrderBook;
use crate::kraken::{
    KrakenBookHeader, KrakenBookMessage, KrakenWireError, parse_kraken_v2_typed_into,
    parse_kraken_v2_value,
};

/// Default benchmark seed for reproducible offline corpora.
pub const DEFAULT_BENCH_SEED: u64 = 2026_0401;

/// Default number of Kraken WS v2 wire messages per measured round.
pub const DEFAULT_BENCH_MESSAGES: usize = 10_000;

/// Default warmup message count applied identically to both paths before timing.
pub const DEFAULT_BENCH_WARMUP: usize = 1_000;

/// Default number of interleaved A/B measurement rounds (`ABBA` cadence).
pub const DEFAULT_BENCH_ROUNDS: usize = 5;

/// Maximum supported benchmark depth (10,000 levels per side) to keep deterministic
/// synthetic price-ladder construction safe from price underflow and excessive memory.
pub const MAX_BENCH_DEPTH: usize = 10_000;

/// Configuration for the reproducible offline Baseline vs. Optimized benchmark.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BenchConfig {
    pub symbol: Symbol,
    pub depth: usize,
    pub messages: usize,
    pub warmup: usize,
    pub rounds: usize,
    pub seed: u64,
}

impl BenchConfig {
    /// Creates a standard depth-10 `BTC/USD` benchmark configuration.
    #[must_use]
    pub fn default_btc() -> Self {
        Self {
            symbol: Symbol::parse("BTC/USD").expect("valid default symbol"),
            depth: 10,
            messages: DEFAULT_BENCH_MESSAGES,
            warmup: DEFAULT_BENCH_WARMUP,
            rounds: DEFAULT_BENCH_ROUNDS,
            seed: DEFAULT_BENCH_SEED,
        }
    }
}

/// Errors produced when configuring or running the offline A/B benchmark.
#[derive(Debug)]
pub enum BenchError {
    InvalidConfig(String),
    Book(BookError),
    Wire(KrakenWireError),
    ParityMismatch { phase: &'static str, detail: String },
    ChecksumFailure { path: &'static str, failures: u64 },
}

impl fmt::Display for BenchError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidConfig(msg) => write!(f, "invalid benchmark configuration: {msg}"),
            Self::Book(err) => write!(f, "benchmark book error: {err}"),
            Self::Wire(err) => write!(f, "benchmark wire parse error: {err}"),
            Self::ParityMismatch { phase, detail } => {
                write!(f, "benchmark parity mismatch in {phase}: {detail}")
            }
            Self::ChecksumFailure { path, failures } => {
                write!(f, "benchmark {path} path saw {failures} CRC32 mismatches")
            }
        }
    }
}

impl Error for BenchError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Book(err) => Some(err),
            Self::Wire(err) => Some(err),
            _ => None,
        }
    }
}

impl From<BookError> for BenchError {
    fn from(err: BookError) -> Self {
        Self::Book(err)
    }
}

impl From<KrakenWireError> for BenchError {
    fn from(err: KrakenWireError) -> Self {
        Self::Wire(err)
    }
}

/// Measured latency and throughput metrics for one implementation path.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PathMetrics {
    pub label: String,
    /// Exact median batch-measured throughput across interleaved rounds (zero per-message timer overhead).
    pub throughput_msgs_per_sec: f64,
    /// Exact median batch-measured mean time per message (`median_batch_ns / messages`).
    pub batch_mean_ns_per_msg: f64,
    /// Nearest-rank ceiling quantiles pooled across balanced AB + BA latency passes (`2 * messages` samples).
    pub latency_samples: usize,
    pub latency_p50_ns: u64,
    pub latency_p95_ns: u64,
    pub latency_p99_ns: u64,
    pub latency_p999_ns: u64,
    pub latency_max_ns: u64,
    /// True when `latency_samples < 1000`, flagging that p99.9 equals the empirical tail maximum.
    pub p999_undersampled: bool,
    pub rounds_total_ns: Vec<u64>,
    pub crc_verifications: u64,
    pub crc_failures: u64,
}

/// Honest static and structural memory comparison (`#![forbid(unsafe_code)]`,
/// zero fabricated allocator metrics).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StructuralMemoryMetrics {
    pub level_size_bytes: usize,
    pub baseline_book_struct_bytes: usize,
    pub optimized_book_struct_bytes: usize,
    /// Actual post-corpus heap bytes allocated by `CompactOrderBook`'s contiguous bid/ask vectors.
    pub optimized_populated_buffer_bytes: usize,
    /// Exact description of Baseline heap allocations.
    pub baseline_parser_model: String,
    /// Exact description of eliminated vs. remaining Optimized allocations.
    pub optimized_parser_model: String,
}

/// Complete reproducible A/B benchmark report comparing Baseline (`BTreeMap` + `Value`)
/// against Optimized (`CompactOrderBook` + streaming `&RawValue` typed visitors).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BenchReport {
    pub engine_version: String,
    pub symbol: String,
    pub depth: usize,
    pub initial_levels_per_side: usize,
    pub messages_per_round: usize,
    pub warmup_messages: usize,
    pub rounds: usize,
    pub seed: u64,
    pub corpus_total_bytes: usize,
    pub schedule: String,
    pub workload_profile: String,
    pub statistics_note: String,
    pub parity_digest_hex: String,
    pub full_frame_parity_verified: bool,
    pub parity_verified: bool,
    pub baseline: PathMetrics,
    pub optimized: PathMetrics,
    /// Ratio `baseline.batch_mean_ns_per_msg / optimized.batch_mean_ns_per_msg` (`None` if denominator is 0).
    pub throughput_speedup_x: Option<f64>,
    pub p50_speedup_x: Option<f64>,
    pub p99_speedup_x: Option<f64>,
    pub structural_memory: StructuralMemoryMetrics,
}

fn fmt_speedup(v: Option<f64>) -> String {
    match v {
        Some(x) => format!("{x:.2}x"),
        None => "n/a".to_owned(),
    }
}

impl BenchReport {
    /// Formats a clean, self-contained benchmark comparison table for CLI output.
    #[must_use]
    pub fn format_text(&self) -> String {
        let mut lines = Vec::new();
        lines.push(format!(
            "BookGuard Offline Hot-Path Benchmark ({} | symbol={} | depth={} | msgs={} | rounds={} | seed={})",
            self.engine_version,
            self.symbol,
            self.depth,
            self.messages_per_round,
            self.rounds,
            self.seed
        ));
        lines.push(format!(
            "Schedule: {} | Warmup: {} msgs/path | Corpus: {} bytes | Full-frame parity: {} (digest={})",
            self.schedule,
            self.warmup_messages,
            self.corpus_total_bytes,
            if self.parity_verified && self.full_frame_parity_verified {
                "VERIFIED"
            } else {
                "MISMATCH"
            },
            self.parity_digest_hex
        ));
        lines.push(format!("Workload: {}", self.workload_profile));
        lines.push("=".repeat(86));
        lines.push(format!(
            "{:<30} {:>16} {:>16} {:>12}",
            "Metric", "Baseline", "Optimized", "Speedup"
        ));
        lines.push("-".repeat(86));
        lines.push(format!(
            "{:<30} {:>13.0} /s {:>13.0} /s {:>12}",
            "Throughput (batch median)",
            self.baseline.throughput_msgs_per_sec,
            self.optimized.throughput_msgs_per_sec,
            fmt_speedup(self.throughput_speedup_x)
        ));
        lines.push(format!(
            "{:<30} {:>13.1} ns {:>13.1} ns {:>12}",
            "Batch mean / msg",
            self.baseline.batch_mean_ns_per_msg,
            self.optimized.batch_mean_ns_per_msg,
            fmt_speedup(self.throughput_speedup_x)
        ));
        lines.push(format!(
            "{:<30} {:>13} ns {:>13} ns {:>12}",
            "Per-msg latency p50*",
            self.baseline.latency_p50_ns,
            self.optimized.latency_p50_ns,
            fmt_speedup(self.p50_speedup_x)
        ));
        lines.push(format!(
            "{:<30} {:>13} ns {:>13} ns {:>12}",
            "Per-msg latency p95*",
            self.baseline.latency_p95_ns,
            self.optimized.latency_p95_ns,
            "-"
        ));
        lines.push(format!(
            "{:<30} {:>13} ns {:>13} ns {:>12}",
            "Per-msg latency p99*",
            self.baseline.latency_p99_ns,
            self.optimized.latency_p99_ns,
            fmt_speedup(self.p99_speedup_x)
        ));
        let p999_label = if self.baseline.p999_undersampled {
            "Per-msg latency p99.9* (low N)"
        } else {
            "Per-msg latency p99.9*"
        };
        lines.push(format!(
            "{:<30} {:>13} ns {:>13} ns {:>12}",
            p999_label, self.baseline.latency_p999_ns, self.optimized.latency_p999_ns, "-"
        ));
        lines.push(format!(
            "{:<30} {:>13} ns {:>13} ns {:>12}",
            "Per-msg latency max*",
            self.baseline.latency_max_ns,
            self.optimized.latency_max_ns,
            "-"
        ));
        lines.push("-".repeat(86));
        lines.push(format!(
            "Structural memory (#![forbid(unsafe_code)]): Level={}B | OrderBook={}B | CompactOrderBook={}B (+{}B populated contiguous buffer)",
            self.structural_memory.level_size_bytes,
            self.structural_memory.baseline_book_struct_bytes,
            self.structural_memory.optimized_book_struct_bytes,
            self.structural_memory.optimized_populated_buffer_bytes
        ));
        lines.push(format!(
            "  Baseline path:  {}",
            self.structural_memory.baseline_parser_model
        ));
        lines.push(format!(
            "  Optimized path: {}",
            self.structural_memory.optimized_parser_model
        ));
        lines.push(format!("* {}", self.statistics_note));
        lines.join("\n")
    }
}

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
        self.next_u64() % upper_exclusive
    }
}

/// Deterministically generates `count` realistic Kraken WS v2 raw JSON text frames
/// populating the FULL configured `depth` per side and exercising top-of-book updates,
/// interior updates across `0..depth`, brand-new price-level insertions (triggering
/// depth eviction), and deletions + re-insertions with valid Kraken WS v2 CRC32 checksums.
pub fn generate_kraken_wire_corpus(
    symbol: &Symbol,
    depth: usize,
    count: usize,
    seed: u64,
) -> Result<Vec<String>, BenchError> {
    if depth == 0 {
        return Err(BookError::InvalidDepth { depth: 0 }.into());
    }
    if depth > MAX_BENCH_DEPTH {
        return Err(BenchError::InvalidConfig(format!(
            "benchmark depth {depth} exceeds supported maximum {MAX_BENCH_DEPTH}"
        )));
    }
    if count == 0 {
        return Err(BenchError::InvalidConfig(
            "benchmark message count must be >= 1".to_owned(),
        ));
    }

    let mut rng = SplitMix64::new(seed ^ 0xBE4C_4040_2026_1234);
    // Use $0.10 spacing (10 cents) with a high enough base bid (at least depth*10 + 10_000_000)
    // so every ladder level stays strictly positive across all depths up to MAX_BENCH_DEPTH.
    let base_bid_cents: u128 = 10_000_000 + u128::from(rng.gen_range(200_000));
    let base_ask_cents: u128 = base_bid_cents + 40;

    let mut bids = Vec::with_capacity(depth);
    let mut asks = Vec::with_capacity(depth);
    for i in 0..depth {
        let off = (i as u128) * 10;
        let bp = Price::new(Decimal::from_parts(base_bid_cents - off, 2)?)?;
        let ap = Price::new(Decimal::from_parts(base_ask_cents + off, 2)?)?;
        let bq = Quantity::new(Decimal::from_parts(
            50_000_000 + u128::from(rng.gen_range(350_000_000)),
            8,
        )?);
        let aq = Quantity::new(Decimal::from_parts(
            50_000_000 + u128::from(rng.gen_range(350_000_000)),
            8,
        )?);
        bids.push(Level::new(bp, bq));
        asks.push(Level::new(ap, aq));
    }

    let mut book = OrderBook::new(symbol.clone(), Some(depth))?;
    book.apply_snapshot(bids.iter().copied(), asks.iter().copied())?;
    let snap_crc = kraken_crc32(&book);

    let mut frames = Vec::with_capacity(count);
    frames.push(format_kraken_wire_message(
        "snapshot",
        symbol,
        &bids,
        &asks,
        snap_crc,
        "2026-03-30T12:00:00.000000Z",
    ));

    // Track dynamic interior/eviction offset ticks between base prices so new insertions
    // never cross the book (`bid < base_bid + 20 < base_ask - 19`).
    for idx in 1..count {
        let mut delta_bids = Vec::new();
        let mut delta_asks = Vec::new();

        let updates = 1 + (rng.gen_range(2) as usize);
        for _ in 0..updates {
            let side_bid = rng.gen_range(2) == 0;
            let op = rng.gen_range(16);

            if op == 0 && depth >= 2 {
                // New intermediate price insertion exercising sorted insert + post-batch tail eviction.
                let slot = rng.gen_range(depth as u64) as u128;
                let fine_off = 1 + u128::from(rng.gen_range(9)); // between $0.10 ladder ticks
                let price_cents = if side_bid {
                    base_bid_cents - slot * 10 - fine_off
                } else {
                    base_ask_cents + slot * 10 + fine_off
                };
                let price = Price::new(Decimal::from_parts(price_cents, 2)?)?;
                let qty = Quantity::new(Decimal::from_parts(
                    20_000_000 + u128::from(rng.gen_range(300_000_000)),
                    8,
                )?);
                if side_bid {
                    delta_bids.push(Level::new(price, qty));
                } else {
                    delta_asks.push(Level::new(price, qty));
                }
            } else {
                // Exercise the FULL configured `depth` (50% top-of-book hot zone, 50% full depth).
                let lvl_idx = if rng.gen_range(2) == 0 {
                    rng.gen_range(depth.min(10) as u64) as usize
                } else {
                    rng.gen_range(depth as u64) as usize
                };
                let is_delete = op == 1;
                let qty_units = if is_delete {
                    0
                } else {
                    10_000_000 + u128::from(rng.gen_range(500_000_000))
                };
                let qty = Quantity::new(Decimal::from_parts(qty_units, 8)?);
                if side_bid {
                    let price = bids[lvl_idx].price;
                    delta_bids.push(Level::new(price, qty));
                } else {
                    let price = asks[lvl_idx].price;
                    delta_asks.push(Level::new(price, qty));
                }
            }
        }

        book.apply_delta(delta_bids.iter().copied(), delta_asks.iter().copied());
        let crc = kraken_crc32(&book);
        let secs = (idx / 1000) % 60;
        let mins = (idx / 60_000) % 60;
        let micros = (idx % 1000) * 1000;
        let ts = format!("2026-03-30T12:{mins:02}:{secs:02}.{micros:06}Z");

        frames.push(format_kraken_wire_message(
            "update",
            symbol,
            &delta_bids,
            &delta_asks,
            crc,
            &ts,
        ));
    }

    Ok(frames)
}

fn format_kraken_wire_message(
    msg_type: &str,
    symbol: &Symbol,
    bids: &[Level],
    asks: &[Level],
    checksum: u32,
    timestamp: &str,
) -> String {
    let mut out = String::with_capacity(256);
    out.push_str(r#"{"channel":"book","type":""#);
    out.push_str(msg_type);
    out.push_str(r#"","data":[{"symbol":""#);
    out.push_str(symbol.as_str());
    out.push_str(r#"","bids":["#);
    for (i, lvl) in bids.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        out.push_str(r#"{"price":"#);
        out.push_str(&lvl.price.to_string());
        out.push_str(r#","qty":"#);
        out.push_str(&lvl.qty.to_string());
        out.push('}');
    }
    out.push_str(r#"],"asks":["#);
    for (i, lvl) in asks.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        out.push_str(r#"{"price":"#);
        out.push_str(&lvl.price.to_string());
        out.push_str(r#","qty":"#);
        out.push_str(&lvl.qty.to_string());
        out.push('}');
    }
    out.push_str(r#"],"checksum":"#);
    out.push_str(&checksum.to_string());
    out.push_str(r#","timestamp":""#);
    out.push_str(timestamp);
    out.push_str(r#""}]}"#);
    out
}

#[inline]
fn fold_decimal(mut h: u64, d: Decimal) -> u64 {
    let m = d.mantissa();
    h = h.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ (m as u64);
    h = h.rotate_left(13) ^ ((m >> 64) as u64);
    h.rotate_left(5) ^ u64::from(d.scale())
}

#[inline]
fn fold_digest(
    acc: u64,
    crc: u32,
    best_bid: Option<Level>,
    best_ask: Option<Level>,
    spread: Option<Decimal>,
    crossed: bool,
) -> u64 {
    let mut h = acc.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ u64::from(crc);
    if let Some(b) = best_bid {
        h = fold_decimal(h, b.price.as_decimal());
        h = fold_decimal(h, b.qty.as_decimal());
    }
    if let Some(a) = best_ask {
        h = fold_decimal(h, a.price.as_decimal());
        h = fold_decimal(h, a.qty.as_decimal());
    }
    match spread {
        Some(s) => {
            h ^= 0xA5A5_5A5A;
            h = fold_decimal(h, s);
        }
        None => {
            h ^= 0x5A5A_A5A5;
        }
    }
    if crossed {
        h ^= 0x1;
    }
    h
}

fn levels_exact_equal(a: &[Level], b: &[Level]) -> bool {
    a.len() == b.len()
        && a.iter().zip(b.iter()).all(|(x, y)| {
            x.price.as_decimal().mantissa() == y.price.as_decimal().mantissa()
                && x.price.as_decimal().scale() == y.price.as_decimal().scale()
                && x.qty.as_decimal().mantissa() == y.qty.as_decimal().mantissa()
                && x.qty.as_decimal().scale() == y.qty.as_decimal().scale()
        })
}

/// Untimed per-frame differential verification applying EACH parser's own decoded payload
/// to its respective book (`parse_kraken_v2_value -> OrderBook`,
/// `parse_kraken_v2_typed_into -> CompactOrderBook`) and verifying:
/// - Exact parsed metadata (kind, symbol, exchange timestamp, checksum)
/// - Exact parsed level mantissas AND scales on both sides
/// - Exact full book state (`CompactOrderBook::matches_order_book` across all depths & scales)
/// - Exact spread value AND scale
/// - Exact Kraken WS v2 CRC32 matching wire checksum.
///
/// Returns `(expected_digest, populated_compact_buffer_bytes)`.
fn verify_full_frame_parity(
    symbol: &Symbol,
    depth: usize,
    frames: &[String],
) -> Result<(u64, usize), BenchError> {
    let mut base_book = OrderBook::new(symbol.clone(), Some(depth))?;
    let mut fast_book = CompactOrderBook::new(symbol.clone(), Some(depth))?;
    let mut bids_buf = Vec::with_capacity(depth.max(16));
    let mut asks_buf = Vec::with_capacity(depth.max(16));
    let mut digest: u64 = 0xCAFE_BABE_1234_5678;

    for (idx, raw) in frames.iter().enumerate() {
        let msg_val = parse_kraken_v2_value(raw)?;
        let hdr_typed = parse_kraken_v2_typed_into(raw, &mut bids_buf, &mut asks_buf)?;

        let wire_crc = match (msg_val, hdr_typed) {
            (
                KrakenBookMessage::Snapshot(p),
                KrakenBookHeader::Snapshot {
                    symbol: ts,
                    checksum: tc,
                    exchange_time: te,
                },
            ) => {
                if p.symbol != ts
                    || p.checksum != tc
                    || p.exchange_time != te
                    || !levels_exact_equal(&p.bids, &bids_buf)
                    || !levels_exact_equal(&p.asks, &asks_buf)
                {
                    return Err(BenchError::ParityMismatch {
                        phase: "full_frame_parse",
                        detail: format!(
                            "frame {idx}: Value snapshot payload/scales diverged from Typed parser"
                        ),
                    });
                }
                base_book.apply_snapshot(p.bids, p.asks)?;
                fast_book.apply_snapshot(bids_buf.iter().copied(), asks_buf.iter().copied())?;
                tc
            }
            (
                KrakenBookMessage::Update(p),
                KrakenBookHeader::Update {
                    symbol: ts,
                    checksum: tc,
                    exchange_time: te,
                },
            ) => {
                if p.symbol != ts
                    || p.checksum != tc
                    || p.exchange_time != te
                    || !levels_exact_equal(&p.bids, &bids_buf)
                    || !levels_exact_equal(&p.asks, &asks_buf)
                {
                    return Err(BenchError::ParityMismatch {
                        phase: "full_frame_parse",
                        detail: format!(
                            "frame {idx}: Value update payload/scales diverged from Typed parser"
                        ),
                    });
                }
                base_book.apply_delta(p.bids, p.asks);
                fast_book.apply_delta(bids_buf.iter().copied(), asks_buf.iter().copied());
                tc
            }
            (KrakenBookMessage::Heartbeat, KrakenBookHeader::Heartbeat)
            | (KrakenBookMessage::Ignored, KrakenBookHeader::Ignored) => continue,
            _ => {
                return Err(BenchError::ParityMismatch {
                    phase: "full_frame_parse",
                    detail: format!("frame {idx}: Value parser variant diverged from Typed parser"),
                });
            }
        };

        let base_crc = kraken_crc32(&base_book);
        let fast_crc = fast_book.kraken_crc32();
        if base_crc != wire_crc || fast_crc != wire_crc {
            return Err(BenchError::ParityMismatch {
                phase: "full_frame_crc",
                detail: format!(
                    "frame {idx}: wire={wire_crc} baseline={base_crc} optimized={fast_crc}"
                ),
            });
        }
        if !fast_book.matches_order_book(&base_book) {
            return Err(BenchError::ParityMismatch {
                phase: "full_frame_book",
                detail: format!("frame {idx}: CompactOrderBook levels diverged from OrderBook"),
            });
        }
        let base_spread = base_book.spread();
        let fast_spread = fast_book.spread();
        if base_spread != fast_spread
            || base_spread.map(Decimal::scale) != fast_spread.map(Decimal::scale)
        {
            return Err(BenchError::ParityMismatch {
                phase: "full_frame_spread",
                detail: format!(
                    "frame {idx}: spread diverged baseline={base_spread:?} optimized={fast_spread:?}"
                ),
            });
        }

        digest = fold_digest(
            digest,
            fast_crc,
            fast_book.best_bid(),
            fast_book.best_ask(),
            fast_spread,
            fast_book.is_crossed(),
        );
    }

    Ok((digest, fast_book.allocated_level_bytes()))
}

fn run_baseline_pass(
    symbol: &Symbol,
    depth: usize,
    frames: &[String],
    record_latencies: bool,
) -> Result<(u64, u64, u64, u64, Vec<u64>), BenchError> {
    let mut book = OrderBook::new(symbol.clone(), Some(depth))?;
    let mut digest: u64 = 0xCAFE_BABE_1234_5678;
    let mut crc_checks: u64 = 0;
    let mut crc_failures: u64 = 0;
    let mut latencies = if record_latencies {
        Vec::with_capacity(frames.len())
    } else {
        Vec::new()
    };

    let start = Instant::now();
    for raw in frames {
        let msg_start = if record_latencies {
            Some(Instant::now())
        } else {
            None
        };

        let msg = parse_kraken_v2_value(black_box(raw.as_str()))?;
        let wire_crc = match msg {
            KrakenBookMessage::Snapshot(p) => {
                book.apply_snapshot(p.bids, p.asks)?;
                p.checksum
            }
            KrakenBookMessage::Update(p) => {
                book.apply_delta(p.bids, p.asks);
                p.checksum
            }
            _ => continue,
        };
        let actual_crc = kraken_crc32(&book);
        crc_checks += 1;
        if actual_crc != wire_crc {
            crc_failures += 1;
        }
        let crossed = book.is_crossed();
        let bb = book.best_bid().copied();
        let ba = book.best_ask().copied();
        let spread = book.spread();
        digest = fold_digest(digest, actual_crc, bb, ba, spread, crossed);

        if let Some(t0) = msg_start {
            latencies.push(u64::try_from(t0.elapsed().as_nanos()).unwrap_or(u64::MAX));
        }
    }
    let elapsed_ns = u64::try_from(start.elapsed().as_nanos()).unwrap_or(u64::MAX);
    Ok((
        black_box(digest),
        elapsed_ns,
        crc_checks,
        crc_failures,
        latencies,
    ))
}

fn run_optimized_pass(
    symbol: &Symbol,
    depth: usize,
    frames: &[String],
    record_latencies: bool,
) -> Result<(u64, u64, u64, u64, Vec<u64>), BenchError> {
    let mut book = CompactOrderBook::new(symbol.clone(), Some(depth))?;
    let mut bids_buf = Vec::with_capacity(depth.max(16));
    let mut asks_buf = Vec::with_capacity(depth.max(16));
    let mut digest: u64 = 0xCAFE_BABE_1234_5678;
    let mut crc_checks: u64 = 0;
    let mut crc_failures: u64 = 0;
    let mut latencies = if record_latencies {
        Vec::with_capacity(frames.len())
    } else {
        Vec::new()
    };

    let start = Instant::now();
    for raw in frames {
        let msg_start = if record_latencies {
            Some(Instant::now())
        } else {
            None
        };

        let header =
            parse_kraken_v2_typed_into(black_box(raw.as_str()), &mut bids_buf, &mut asks_buf)?;
        let wire_crc = match header {
            KrakenBookHeader::Snapshot { checksum, .. } => {
                book.apply_snapshot(bids_buf.iter().copied(), asks_buf.iter().copied())?;
                checksum
            }
            KrakenBookHeader::Update { checksum, .. } => {
                book.apply_delta(bids_buf.iter().copied(), asks_buf.iter().copied());
                checksum
            }
            _ => continue,
        };
        let actual_crc = book.kraken_crc32();
        crc_checks += 1;
        if actual_crc != wire_crc {
            crc_failures += 1;
        }
        let crossed = book.is_crossed();
        let bb = book.best_bid();
        let ba = book.best_ask();
        let spread = book.spread();
        digest = fold_digest(digest, actual_crc, bb, ba, spread, crossed);

        if let Some(t0) = msg_start {
            latencies.push(u64::try_from(t0.elapsed().as_nanos()).unwrap_or(u64::MAX));
        }
    }
    let elapsed_ns = u64::try_from(start.elapsed().as_nanos()).unwrap_or(u64::MAX);
    Ok((
        black_box(digest),
        elapsed_ns,
        crc_checks,
        crc_failures,
        latencies,
    ))
}

/// Nearest-rank ceiling percentile: index = ceil(N * num / den) - 1 (clamped to valid range).
fn percentile_nearest_rank(sorted: &[u64], num: usize, den: usize) -> u64 {
    if sorted.is_empty() {
        return 0;
    }
    let rank = sorted.len().saturating_mul(num).div_ceil(den);
    let idx = rank.saturating_sub(1).min(sorted.len() - 1);
    sorted[idx]
}

/// Exact statistical median (averages the two middle values when `values.len()` is even).
fn median_f64(values: &[u64]) -> f64 {
    let mut s = values.to_vec();
    s.sort_unstable();
    let n = s.len();
    if n % 2 == 1 {
        s[n / 2] as f64
    } else {
        (s[n / 2 - 1] as f64 + s[n / 2] as f64) / 2.0
    }
}

fn checked_speedup(baseline: f64, optimized: f64) -> Option<f64> {
    if optimized > 0.0 && baseline.is_finite() && optimized.is_finite() {
        Some(baseline / optimized)
    } else {
        None
    }
}

/// Runs a reproducible, interleaved (`ABBA`) offline benchmark comparing
/// Baseline (`serde_json::Value` + `OrderBook` `BTreeMap`) vs. Optimized
/// (streaming `&RawValue` typed visitors + `CompactOrderBook` contiguous sorted arrays).
pub fn run_hot_path_benchmark(config: &BenchConfig) -> Result<BenchReport, BenchError> {
    if config.depth == 0 {
        return Err(BookError::InvalidDepth { depth: 0 }.into());
    }
    if config.depth > MAX_BENCH_DEPTH {
        return Err(BenchError::InvalidConfig(format!(
            "benchmark depth {} exceeds supported maximum {MAX_BENCH_DEPTH}",
            config.depth
        )));
    }
    if config.messages == 0 {
        return Err(BenchError::InvalidConfig(
            "messages must be >= 1".to_owned(),
        ));
    }
    if config.rounds == 0 {
        return Err(BenchError::InvalidConfig("rounds must be >= 1".to_owned()));
    }

    let frames =
        generate_kraken_wire_corpus(&config.symbol, config.depth, config.messages, config.seed)?;
    let corpus_total_bytes: usize = frames.iter().map(String::len).sum();

    // 1. Untimed full per-frame differential parity verification over the entire corpus,
    //    applying each parser's own payload to its respective book.
    let (expected_digest, optimized_populated_buffer_bytes) =
        verify_full_frame_parity(&config.symbol, config.depth, &frames)?;

    // 2. Identical warmup for both paths before any timed measurement.
    if config.warmup > 0 {
        let warmup_slice = &frames[..config.warmup.min(frames.len())];
        let (wb, _, _, wbf, _) =
            run_baseline_pass(&config.symbol, config.depth, warmup_slice, false)?;
        let (wo, _, _, wof, _) =
            run_optimized_pass(&config.symbol, config.depth, warmup_slice, false)?;
        if wb != wo {
            return Err(BenchError::ParityMismatch {
                phase: "warmup",
                detail: format!("baseline={wb:#018x} vs optimized={wo:#018x}"),
            });
        }
        if wbf > 0 {
            return Err(BenchError::ChecksumFailure {
                path: "baseline(warmup)",
                failures: wbf,
            });
        }
        if wof > 0 {
            return Err(BenchError::ChecksumFailure {
                path: "optimized(warmup)",
                failures: wof,
            });
        }
    }

    // 3. Interleaved batch-throughput rounds (even round: B->O; odd round: O->B).
    let mut base_rounds_ns = Vec::with_capacity(config.rounds);
    let mut opt_rounds_ns = Vec::with_capacity(config.rounds);
    let mut base_crc_checks: u64 = 0;
    let mut opt_crc_checks: u64 = 0;

    for round in 0..config.rounds {
        let (bd, bt, bc, bfail, od, ot, oc, ofail) = if round % 2 == 0 {
            let (bd, bt, bc, bfail, _) =
                run_baseline_pass(&config.symbol, config.depth, &frames, false)?;
            let (od, ot, oc, ofail, _) =
                run_optimized_pass(&config.symbol, config.depth, &frames, false)?;
            (bd, bt, bc, bfail, od, ot, oc, ofail)
        } else {
            let (od, ot, oc, ofail, _) =
                run_optimized_pass(&config.symbol, config.depth, &frames, false)?;
            let (bd, bt, bc, bfail, _) =
                run_baseline_pass(&config.symbol, config.depth, &frames, false)?;
            (bd, bt, bc, bfail, od, ot, oc, ofail)
        };

        if bd != expected_digest || od != expected_digest {
            return Err(BenchError::ParityMismatch {
                phase: "batch_round",
                detail: format!(
                    "round {}: expected={expected_digest:#018x} baseline={bd:#018x} optimized={od:#018x}",
                    round + 1
                ),
            });
        }
        if bfail > 0 {
            return Err(BenchError::ChecksumFailure {
                path: "baseline",
                failures: bfail,
            });
        }
        if ofail > 0 {
            return Err(BenchError::ChecksumFailure {
                path: "optimized",
                failures: ofail,
            });
        }

        base_crc_checks = bc;
        opt_crc_checks = oc;
        base_rounds_ns.push(bt.max(1));
        opt_rounds_ns.push(ot.max(1));
    }

    // 4. Balanced paired AB + BA per-message latency passes (fresh books each pass,
    //    parity & CRC verified on every pass, pooled equally: 2 * messages samples/path).
    let (lb1_d, _, _, lb1_fail, mut base_lats) =
        run_baseline_pass(&config.symbol, config.depth, &frames, true)?;
    let (lo1_d, _, _, lo1_fail, mut opt_lats) =
        run_optimized_pass(&config.symbol, config.depth, &frames, true)?;
    let (lo2_d, _, _, lo2_fail, opt_lats_ba) =
        run_optimized_pass(&config.symbol, config.depth, &frames, true)?;
    let (lb2_d, _, _, lb2_fail, base_lats_ba) =
        run_baseline_pass(&config.symbol, config.depth, &frames, true)?;

    if lb1_d != expected_digest
        || lo1_d != expected_digest
        || lb2_d != expected_digest
        || lo2_d != expected_digest
    {
        return Err(BenchError::ParityMismatch {
            phase: "latency_pass",
            detail: format!(
                "expected={expected_digest:#018x} ab=({lb1_d:#018x},{lo1_d:#018x}) ba=({lb2_d:#018x},{lo2_d:#018x})"
            ),
        });
    }
    if lb1_fail > 0 || lb2_fail > 0 {
        return Err(BenchError::ChecksumFailure {
            path: "baseline(latency)",
            failures: lb1_fail + lb2_fail,
        });
    }
    if lo1_fail > 0 || lo2_fail > 0 {
        return Err(BenchError::ChecksumFailure {
            path: "optimized(latency)",
            failures: lo1_fail + lo2_fail,
        });
    }

    base_lats.extend(base_lats_ba);
    opt_lats.extend(opt_lats_ba);
    base_lats.sort_unstable();
    opt_lats.sort_unstable();

    let latency_samples = base_lats.len();
    let p999_undersampled = latency_samples < 1_000;

    let base_med_ns = median_f64(&base_rounds_ns);
    let opt_med_ns = median_f64(&opt_rounds_ns);
    let msgs_f64 = config.messages as f64;

    let base_mean_ns = base_med_ns / msgs_f64;
    let opt_mean_ns = opt_med_ns / msgs_f64;
    let base_tps = msgs_f64 * 1_000_000_000.0 / base_med_ns;
    let opt_tps = msgs_f64 * 1_000_000_000.0 / opt_med_ns;

    let base_p50 = percentile_nearest_rank(&base_lats, 50, 100);
    let base_p95 = percentile_nearest_rank(&base_lats, 95, 100);
    let base_p99 = percentile_nearest_rank(&base_lats, 99, 100);
    let base_p999 = percentile_nearest_rank(&base_lats, 999, 1000);
    let base_max = *base_lats.last().unwrap_or(&0);

    let opt_p50 = percentile_nearest_rank(&opt_lats, 50, 100);
    let opt_p95 = percentile_nearest_rank(&opt_lats, 95, 100);
    let opt_p99 = percentile_nearest_rank(&opt_lats, 99, 100);
    let opt_p999 = percentile_nearest_rank(&opt_lats, 999, 1000);
    let opt_max = *opt_lats.last().unwrap_or(&0);

    let structural_memory = StructuralMemoryMetrics {
        level_size_bytes: size_of::<Level>(),
        baseline_book_struct_bytes: size_of::<OrderBook>(),
        optimized_book_struct_bytes: size_of::<CompactOrderBook>(),
        optimized_populated_buffer_bytes,
        baseline_parser_model: "serde_json::Value AST + per-field String/Map heap allocations + owned Vec<Level> + BTreeMap nodes".to_owned(),
        optimized_parser_model: "eliminates Value AST, temp level Vecs, per-price/qty Strings & BTreeMap nodes via streaming &RawValue visitors + reusable Vec<Level> + CompactOrderBook (still allocates 1 owned Symbol per frame)".to_owned(),
    };

    Ok(BenchReport {
        engine_version: VERSION.to_owned(),
        symbol: config.symbol.as_str().to_owned(),
        depth: config.depth,
        initial_levels_per_side: config.depth,
        messages_per_round: config.messages,
        warmup_messages: config.warmup.min(config.messages),
        rounds: config.rounds,
        seed: config.seed,
        corpus_total_bytes,
        schedule: "batch: interleaved AB/BA rounds; latency: balanced paired AB+BA passes"
            .to_owned(),
        workload_profile: format!(
            "full depth={} initialized per side; updates span top-of-book, full interior 0..{}, deletions, and new-price insertions with eviction",
            config.depth, config.depth
        ),
        statistics_note: format!(
            "Batch medians average the two middle rounds when even. Per-message quantiles use nearest-rank ceiling over {latency_samples} pooled AB+BA samples/path and include Instant::now() call overhead."
        ),
        parity_digest_hex: format!("{expected_digest:016x}"),
        full_frame_parity_verified: true,
        parity_verified: true,
        baseline: PathMetrics {
            label: "Baseline (Value + BTreeMap)".to_owned(),
            throughput_msgs_per_sec: base_tps,
            batch_mean_ns_per_msg: base_mean_ns,
            latency_samples,
            latency_p50_ns: base_p50,
            latency_p95_ns: base_p95,
            latency_p99_ns: base_p99,
            latency_p999_ns: base_p999,
            latency_max_ns: base_max,
            p999_undersampled,
            rounds_total_ns: base_rounds_ns,
            crc_verifications: base_crc_checks,
            crc_failures: 0,
        },
        optimized: PathMetrics {
            label: "Optimized (Streaming RawValue + CompactOrderBook)".to_owned(),
            throughput_msgs_per_sec: opt_tps,
            batch_mean_ns_per_msg: opt_mean_ns,
            latency_samples,
            latency_p50_ns: opt_p50,
            latency_p95_ns: opt_p95,
            latency_p99_ns: opt_p99,
            latency_p999_ns: opt_p999,
            latency_max_ns: opt_max,
            p999_undersampled,
            rounds_total_ns: opt_rounds_ns,
            crc_verifications: opt_crc_checks,
            crc_failures: 0,
        },
        throughput_speedup_x: checked_speedup(base_mean_ns, opt_mean_ns),
        p50_speedup_x: checked_speedup(base_p50 as f64, opt_p50 as f64),
        p99_speedup_x: checked_speedup(base_p99 as f64, opt_p99 as f64),
        structural_memory,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn offline_benchmark_verifies_full_frame_parity_balanced_latency_and_full_depth() {
        let cfg = BenchConfig {
            symbol: Symbol::parse("BTC/USD").unwrap(),
            depth: 50,
            messages: 200,
            warmup: 20,
            rounds: 4, // even round count exercises exact average median
            seed: DEFAULT_BENCH_SEED,
        };
        let report_a = run_hot_path_benchmark(&cfg).unwrap();
        let report_b = run_hot_path_benchmark(&cfg).unwrap();

        assert!(report_a.parity_verified);
        assert!(report_a.full_frame_parity_verified);
        assert_eq!(report_a.initial_levels_per_side, 50);
        assert_eq!(report_a.baseline.latency_samples, 400); // 2 * 200 pooled AB+BA
        assert_eq!(report_a.optimized.latency_samples, 400);
        assert!(report_a.baseline.p999_undersampled); // 400 < 1000
        assert_eq!(report_a.parity_digest_hex, report_b.parity_digest_hex);
        assert_eq!(report_a.baseline.crc_verifications, 200);
        assert_eq!(report_a.optimized.crc_verifications, 200);
        assert_eq!(report_a.baseline.crc_failures, 0);
        assert_eq!(report_a.optimized.crc_failures, 0);

        let text = report_a.format_text();
        assert!(text.contains("Full-frame parity: VERIFIED"));
        assert!(text.contains("depth=50"));
    }

    #[test]
    fn benchmark_rejects_invalid_depth_messages_or_rounds() {
        let mut cfg = BenchConfig::default_btc();
        cfg.depth = 0;
        assert!(run_hot_path_benchmark(&cfg).is_err());

        cfg = BenchConfig::default_btc();
        cfg.depth = MAX_BENCH_DEPTH + 1;
        assert!(run_hot_path_benchmark(&cfg).is_err());

        cfg = BenchConfig::default_btc();
        cfg.messages = 0;
        assert!(run_hot_path_benchmark(&cfg).is_err());

        cfg = BenchConfig::default_btc();
        cfg.rounds = 0;
        assert!(run_hot_path_benchmark(&cfg).is_err());
    }

    #[test]
    fn exact_median_and_nearest_rank_percentile_conventions() {
        assert_eq!(median_f64(&[10, 20, 30, 40]), 25.0);
        assert_eq!(median_f64(&[10, 20, 30]), 20.0);
        let data: Vec<u64> = (1..=100).collect();
        assert_eq!(percentile_nearest_rank(&data, 50, 100), 50);
        assert_eq!(percentile_nearest_rank(&data, 95, 100), 95);
        assert_eq!(percentile_nearest_rank(&data, 99, 100), 99);
        assert_eq!(checked_speedup(100.0, 0.0), None);
    }
}
