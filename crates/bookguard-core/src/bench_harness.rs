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
    ParityMismatch {
        round: usize,
        baseline_digest: u64,
        optimized_digest: u64,
    },
    ChecksumFailure {
        path: &'static str,
        failures: u64,
    },
}

impl fmt::Display for BenchError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidConfig(msg) => write!(f, "invalid benchmark configuration: {msg}"),
            Self::Book(err) => write!(f, "benchmark book error: {err}"),
            Self::Wire(err) => write!(f, "benchmark wire parse error: {err}"),
            Self::ParityMismatch {
                round,
                baseline_digest,
                optimized_digest,
            } => write!(
                f,
                "benchmark parity mismatch in round {round}: baseline={baseline_digest:#018x} vs optimized={optimized_digest:#018x}"
            ),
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
    /// Median batch-measured throughput across interleaved rounds (zero per-message timer overhead).
    pub throughput_msgs_per_sec: f64,
    /// Median batch-measured mean time per message (`total_batch_ns / messages`).
    pub batch_mean_ns_per_msg: f64,
    /// Per-message latency quantiles measured in a dedicated interleaved pass (includes timer call).
    pub latency_p50_ns: u64,
    pub latency_p95_ns: u64,
    pub latency_p99_ns: u64,
    pub latency_p999_ns: u64,
    pub latency_max_ns: u64,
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
    /// Contiguous pre-allocated capacity bytes for `CompactOrderBook` at configured depth.
    pub optimized_contiguous_buffer_bytes: usize,
    /// Analytical per-message dynamic `serde_json::Value` tree allocation note.
    pub baseline_parser_model: String,
    pub optimized_parser_model: String,
}

/// Complete reproducible A/B benchmark report comparing Baseline (`BTreeMap` + `Value`)
/// against Optimized (`CompactOrderBook` + borrowed `&RawValue` typed parser).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BenchReport {
    pub engine_version: String,
    pub symbol: String,
    pub depth: usize,
    pub messages_per_round: usize,
    pub warmup_messages: usize,
    pub rounds: usize,
    pub seed: u64,
    pub corpus_total_bytes: usize,
    pub schedule: String,
    pub parity_digest_hex: String,
    pub parity_verified: bool,
    pub baseline: PathMetrics,
    pub optimized: PathMetrics,
    /// Ratio `baseline.batch_mean_ns_per_msg / optimized.batch_mean_ns_per_msg`.
    pub throughput_speedup_x: f64,
    pub p50_speedup_x: f64,
    pub p99_speedup_x: f64,
    pub structural_memory: StructuralMemoryMetrics,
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
            "Schedule: {} | Warmup: {} msgs/path | Corpus: {} bytes | Parity: {} (digest={})",
            self.schedule,
            self.warmup_messages,
            self.corpus_total_bytes,
            if self.parity_verified {
                "VERIFIED"
            } else {
                "MISMATCH"
            },
            self.parity_digest_hex
        ));
        lines.push("=".repeat(86));
        lines.push(format!(
            "{:<30} {:>16} {:>16} {:>12}",
            "Metric", "Baseline", "Optimized", "Speedup"
        ));
        lines.push("-".repeat(86));
        lines.push(format!(
            "{:<30} {:>13.0} /s {:>13.0} /s {:>11.2}x",
            "Throughput (batch median)",
            self.baseline.throughput_msgs_per_sec,
            self.optimized.throughput_msgs_per_sec,
            self.throughput_speedup_x
        ));
        lines.push(format!(
            "{:<30} {:>13.1} ns {:>13.1} ns {:>11.2}x",
            "Batch mean / msg",
            self.baseline.batch_mean_ns_per_msg,
            self.optimized.batch_mean_ns_per_msg,
            self.throughput_speedup_x
        ));
        lines.push(format!(
            "{:<30} {:>13} ns {:>13} ns {:>11.2}x",
            "Per-msg latency p50*",
            self.baseline.latency_p50_ns,
            self.optimized.latency_p50_ns,
            self.p50_speedup_x
        ));
        lines.push(format!(
            "{:<30} {:>13} ns {:>13} ns {:>12}",
            "Per-msg latency p95*",
            self.baseline.latency_p95_ns,
            self.optimized.latency_p95_ns,
            "-"
        ));
        lines.push(format!(
            "{:<30} {:>13} ns {:>13} ns {:>11.2}x",
            "Per-msg latency p99*",
            self.baseline.latency_p99_ns,
            self.optimized.latency_p99_ns,
            self.p99_speedup_x
        ));
        lines.push(format!(
            "{:<30} {:>13} ns {:>13} ns {:>12}",
            "Per-msg latency p99.9*",
            self.baseline.latency_p999_ns,
            self.optimized.latency_p999_ns,
            "-"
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
            "Structural memory (#![forbid(unsafe_code)]): Level={}B | OrderBook={}B | CompactOrderBook={}B (+{}B contiguous buffer)",
            self.structural_memory.level_size_bytes,
            self.structural_memory.baseline_book_struct_bytes,
            self.structural_memory.optimized_book_struct_bytes,
            self.structural_memory.optimized_contiguous_buffer_bytes
        ));
        lines.push(format!(
            "  Baseline path:  {}",
            self.structural_memory.baseline_parser_model
        ));
        lines.push(format!(
            "  Optimized path: {}",
            self.structural_memory.optimized_parser_model
        ));
        lines.push(
            "* Per-message quantiles are measured in a separate interleaved pass and include Instant::now() call overhead."
                .to_owned(),
        );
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
/// (1 `snapshot` + `count - 1` `update` frames with exact trailing-zero JSON numbers
/// and valid Kraken WS v2 CRC32 checksums).
pub fn generate_kraken_wire_corpus(
    symbol: &Symbol,
    depth: usize,
    count: usize,
    seed: u64,
) -> Result<Vec<String>, BenchError> {
    if depth == 0 {
        return Err(BookError::InvalidDepth { depth: 0 }.into());
    }
    if count == 0 {
        return Err(BenchError::InvalidConfig(
            "benchmark message count must be >= 1".to_owned(),
        ));
    }

    let mut rng = SplitMix64::new(seed ^ 0xBE4C_4040_2026_1234);
    let init_levels = depth.min(25);
    let base_bid_cents: u128 = 9_500_000 + u128::from(rng.gen_range(200_000));
    let base_ask_cents: u128 = base_bid_cents + 50;

    let mut bids = Vec::with_capacity(init_levels);
    let mut asks = Vec::with_capacity(init_levels);
    for i in 0..init_levels {
        let off = (i as u128) * 50;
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

    let active = init_levels.min(10);
    for idx in 1..count {
        let mut delta_bids = Vec::new();
        let mut delta_asks = Vec::new();

        // Mix single-side and dual-side updates + occasional level deletion + reinsertion.
        let updates = 1 + (rng.gen_range(2) as usize);
        for _ in 0..updates {
            let side_bid = rng.gen_range(2) == 0;
            let lvl_idx = rng.gen_range(active as u64) as usize;
            let is_delete = rng.gen_range(16) == 0;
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
fn fold_digest(
    acc: u64,
    crc: u32,
    best_bid: Option<Level>,
    best_ask: Option<Level>,
    crossed: bool,
) -> u64 {
    let mut h = acc.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ u64::from(crc);
    if let Some(b) = best_bid {
        h = h.rotate_left(7) ^ (b.price.as_decimal().mantissa() as u64);
        h = h.rotate_left(5) ^ (b.qty.as_decimal().mantissa() as u64);
    }
    if let Some(a) = best_ask {
        h = h.rotate_left(11) ^ (a.price.as_decimal().mantissa() as u64);
        h = h.rotate_left(3) ^ (a.qty.as_decimal().mantissa() as u64);
    }
    if crossed {
        h ^= 0x1;
    }
    h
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
        let bb = book.best_bid();
        let ba = book.best_ask();
        let _spread = black_box(book.spread());
        digest = fold_digest(digest, actual_crc, bb.copied(), ba.copied(), crossed);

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
        let _spread = black_box(book.spread());
        digest = fold_digest(digest, actual_crc, bb, ba, crossed);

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

fn percentile_sorted(sorted: &[u64], num: usize, den: usize) -> u64 {
    if sorted.is_empty() {
        return 0;
    }
    let idx = ((sorted.len() - 1).saturating_mul(num)) / den;
    sorted[idx.min(sorted.len() - 1)]
}

fn median_u64(values: &[u64]) -> u64 {
    let mut s = values.to_vec();
    s.sort_unstable();
    s[s.len() / 2]
}

fn safe_ratio(numerator: f64, denominator: f64) -> f64 {
    if denominator <= 0.0 {
        0.0
    } else {
        numerator / denominator
    }
}

/// Runs a reproducible, interleaved (`ABBA`) offline benchmark comparing
/// Baseline (`serde_json::Value` + `OrderBook` `BTreeMap`) vs. Optimized
/// (borrowed `&RawValue` typed parser + `CompactOrderBook` contiguous sorted arrays).
pub fn run_hot_path_benchmark(config: &BenchConfig) -> Result<BenchReport, BenchError> {
    if config.depth == 0 {
        return Err(BookError::InvalidDepth { depth: 0 }.into());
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

    // Identical warmup for both paths before any timed round.
    if config.warmup > 0 {
        let warmup_slice = &frames[..config.warmup.min(frames.len())];
        let (wb, _, _, wbf, _) =
            run_baseline_pass(&config.symbol, config.depth, warmup_slice, false)?;
        let (wo, _, _, wof, _) =
            run_optimized_pass(&config.symbol, config.depth, warmup_slice, false)?;
        if wb != wo {
            return Err(BenchError::ParityMismatch {
                round: 0,
                baseline_digest: wb,
                optimized_digest: wo,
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

    // Interleaved batch-throughput rounds (even round: B then O; odd round: O then B).
    let mut base_rounds_ns = Vec::with_capacity(config.rounds);
    let mut opt_rounds_ns = Vec::with_capacity(config.rounds);
    let mut final_digest: u64 = 0;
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

        if bd != od {
            return Err(BenchError::ParityMismatch {
                round: round + 1,
                baseline_digest: bd,
                optimized_digest: od,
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

        final_digest = bd;
        base_crc_checks = bc;
        opt_crc_checks = oc;
        base_rounds_ns.push(bt.max(1));
        opt_rounds_ns.push(ot.max(1));
    }

    // Dedicated per-message latency pass (interleaved cleanly: optimized then baseline if rounds even).
    let (_, _, _, _, mut opt_lats) =
        run_optimized_pass(&config.symbol, config.depth, &frames, true)?;
    let (_, _, _, _, mut base_lats) =
        run_baseline_pass(&config.symbol, config.depth, &frames, true)?;
    base_lats.sort_unstable();
    opt_lats.sort_unstable();

    let base_med_ns = median_u64(&base_rounds_ns) as f64;
    let opt_med_ns = median_u64(&opt_rounds_ns) as f64;
    let msgs_f64 = config.messages as f64;

    let base_mean_ns = base_med_ns / msgs_f64;
    let opt_mean_ns = opt_med_ns / msgs_f64;
    let base_tps = msgs_f64 * 1_000_000_000.0 / base_med_ns;
    let opt_tps = msgs_f64 * 1_000_000_000.0 / opt_med_ns;

    let base_p50 = percentile_sorted(&base_lats, 50, 100);
    let base_p95 = percentile_sorted(&base_lats, 95, 100);
    let base_p99 = percentile_sorted(&base_lats, 99, 100);
    let base_p999 = percentile_sorted(&base_lats, 999, 1000);
    let base_max = *base_lats.last().unwrap_or(&0);

    let opt_p50 = percentile_sorted(&opt_lats, 50, 100);
    let opt_p95 = percentile_sorted(&opt_lats, 95, 100);
    let opt_p99 = percentile_sorted(&opt_lats, 99, 100);
    let opt_p999 = percentile_sorted(&opt_lats, 999, 1000);
    let opt_max = *opt_lats.last().unwrap_or(&0);

    let compact_cap = config.depth.min(1_024).saturating_add(4);
    let structural_memory = StructuralMemoryMetrics {
        level_size_bytes: size_of::<Level>(),
        baseline_book_struct_bytes: size_of::<OrderBook>(),
        optimized_book_struct_bytes: size_of::<CompactOrderBook>(),
        optimized_contiguous_buffer_bytes: 2 * compact_cap * size_of::<Level>(),
        baseline_parser_model: "serde_json::Value AST + per-field String/Map heap allocations + BTreeMap nodes".to_owned(),
        optimized_parser_model: "borrowed &RawValue typed parser + reusable Vec<Level> scratch + pre-allocated CompactOrderBook".to_owned(),
    };

    Ok(BenchReport {
        engine_version: VERSION.to_owned(),
        symbol: config.symbol.as_str().to_owned(),
        depth: config.depth,
        messages_per_round: config.messages,
        warmup_messages: config.warmup.min(config.messages),
        rounds: config.rounds,
        seed: config.seed,
        corpus_total_bytes,
        schedule: "interleaved A/B (even=Base->Opt, odd=Opt->Base)".to_owned(),
        parity_digest_hex: format!("{final_digest:016x}"),
        parity_verified: true,
        baseline: PathMetrics {
            label: "Baseline (Value + BTreeMap)".to_owned(),
            throughput_msgs_per_sec: base_tps,
            batch_mean_ns_per_msg: base_mean_ns,
            latency_p50_ns: base_p50,
            latency_p95_ns: base_p95,
            latency_p99_ns: base_p99,
            latency_p999_ns: base_p999,
            latency_max_ns: base_max,
            rounds_total_ns: base_rounds_ns,
            crc_verifications: base_crc_checks,
            crc_failures: 0,
        },
        optimized: PathMetrics {
            label: "Optimized (Typed RawValue + CompactOrderBook)".to_owned(),
            throughput_msgs_per_sec: opt_tps,
            batch_mean_ns_per_msg: opt_mean_ns,
            latency_p50_ns: opt_p50,
            latency_p95_ns: opt_p95,
            latency_p99_ns: opt_p99,
            latency_p999_ns: opt_p999,
            latency_max_ns: opt_max,
            rounds_total_ns: opt_rounds_ns,
            crc_verifications: opt_crc_checks,
            crc_failures: 0,
        },
        throughput_speedup_x: safe_ratio(base_mean_ns, opt_mean_ns),
        p50_speedup_x: safe_ratio(base_p50 as f64, opt_p50 as f64),
        p99_speedup_x: safe_ratio(base_p99 as f64, opt_p99 as f64),
        structural_memory,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn offline_benchmark_verifies_exact_baseline_vs_optimized_parity_and_zero_crc_failures() {
        let cfg = BenchConfig {
            symbol: Symbol::parse("BTC/USD").unwrap(),
            depth: 10,
            messages: 200,
            warmup: 20,
            rounds: 3,
            seed: DEFAULT_BENCH_SEED,
        };
        let report_a = run_hot_path_benchmark(&cfg).unwrap();
        let report_b = run_hot_path_benchmark(&cfg).unwrap();

        assert!(report_a.parity_verified);
        assert_eq!(report_a.parity_digest_hex, report_b.parity_digest_hex);
        assert_eq!(report_a.baseline.crc_verifications, 200);
        assert_eq!(report_a.optimized.crc_verifications, 200);
        assert_eq!(report_a.baseline.crc_failures, 0);
        assert_eq!(report_a.optimized.crc_failures, 0);

        let text = report_a.format_text();
        assert!(text.contains("Parity: VERIFIED"));
        assert!(text.contains("Baseline"));
        assert!(text.contains("Optimized"));
    }

    #[test]
    fn benchmark_rejects_zero_depth_messages_or_rounds() {
        let mut cfg = BenchConfig::default_btc();
        cfg.depth = 0;
        assert!(run_hot_path_benchmark(&cfg).is_err());

        cfg = BenchConfig::default_btc();
        cfg.messages = 0;
        assert!(run_hot_path_benchmark(&cfg).is_err());

        cfg = BenchConfig::default_btc();
        cfg.rounds = 0;
        assert!(run_hot_path_benchmark(&cfg).is_err());
    }
}
