#![forbid(unsafe_code)]

use std::cmp::Ordering;
use std::collections::BTreeSet;
use std::collections::hash_map::DefaultHasher;
use std::fs::{self, OpenOptions};
use std::hash::{Hash, Hasher};
use std::io;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering as AtomicOrdering};
use std::time::Duration;

use bookguard_core::decimal::MAX_SCALE;
use bookguard_core::journal::FRAME_HEADER_LEN;
use bookguard_core::{
    BookEngine, CompactOrderBook, Decimal, EngineConfig, EngineEvent, EventTimestamps,
    ExchangeTimeNs, FaultMode, FaultSpec, HealthState, InvalidationReason, JournalError,
    JournalRecord, JournalWriter, Level, OrderBook, Price, Quantity, ReceiptTimeNs,
    SessionManifest, Symbol, SyncMode, generate_kraken_wire_corpus, kraken_checksum_payload,
    kraken_crc32, parse_kraken_v2_typed, parse_kraken_v2_value, read_journal_strict,
    recover_journal, replay_events, run_fault_scenario, scan_journal_bytes,
};
use proptest::prelude::*;

static PROPTEST_TMP_SEQ: AtomicU64 = AtomicU64::new(0);

/// Exclusive RAII temporary directory guard using atomic `fs::create_dir` retries.
struct TempDirGuard {
    path: PathBuf,
}

impl TempDirGuard {
    fn new(tag: &str) -> Self {
        let pid = std::process::id();
        let base = std::env::temp_dir();
        for _ in 0..1_024 {
            let seq = PROPTEST_TMP_SEQ.fetch_add(1, AtomicOrdering::Relaxed);
            let path = base.join(format!("bookguard_prop_{tag}_{pid}_{seq}"));
            match fs::create_dir(&path) {
                Ok(()) => return Self { path },
                Err(err) if err.kind() == io::ErrorKind::AlreadyExists => continue,
                Err(err) => panic!("failed to create exclusive temp dir: {err}"),
            }
        }
        panic!("failed to allocate unique temp dir after retries");
    }
}

impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

fn pow10_u128(exp: u8) -> u128 {
    10u128.pow(u32::from(exp))
}

/// Independent exact rational comparison via `(integer_part, scaled_1e18_fraction)`
/// so we cross-check `Decimal::cmp` without reusing its implementation.
fn independent_decimal_cmp(a_m: u128, a_s: u8, b_m: u128, b_s: u8) -> Ordering {
    let a_div = pow10_u128(a_s);
    let b_div = pow10_u128(b_s);
    let a_int = a_m / a_div;
    let b_int = b_m / b_div;
    match a_int.cmp(&b_int) {
        Ordering::Equal => {
            let a_frac = (a_m % a_div) * pow10_u128(MAX_SCALE - a_s);
            let b_frac = (b_m % b_div) * pow10_u128(MAX_SCALE - b_s);
            a_frac.cmp(&b_frac)
        }
        non_eq => non_eq,
    }
}

fn hash_decimal(d: Decimal) -> u64 {
    let mut h = DefaultHasher::new();
    d.hash(&mut h);
    h.finish()
}

/// Fully independent textbook Kraken WS v2 CRC32 payload reference:
/// sorts all levels independently and takes top 10 asks (low->high) + top 10 bids (high->low)
/// without calling `OrderBook::top_asks` / `OrderBook::top_bids` or `KRAKEN_CHECKSUM_DEPTH`.
fn textbook_kraken_payload(book: &OrderBook) -> String {
    fn strip_field(s: &str) -> String {
        let no_dot: String = s.chars().filter(|&c| c != '.').collect();
        no_dot.trim_start_matches('0').to_owned()
    }

    let mut asks: Vec<Level> = book.asks().copied().collect();
    asks.sort_by_key(|a| a.price);

    let mut bids: Vec<Level> = book.bids().copied().collect();
    bids.sort_by_key(|b| std::cmp::Reverse(b.price));

    let mut out = String::new();
    for level in asks.into_iter().take(10) {
        out.push_str(&strip_field(&level.price.to_string()));
        out.push_str(&strip_field(&level.qty.to_string()));
    }
    for level in bids.into_iter().take(10) {
        out.push_str(&strip_field(&level.price.to_string()));
        out.push_str(&strip_field(&level.qty.to_string()));
    }
    out
}

/// Deduplicates generated snapshot levels by numerical price (keeping first occurrence)
/// so valid-snapshot properties never fail spuriously on duplicate same-side prices.
fn dedup_snapshot_levels(levels: Vec<Level>) -> Vec<Level> {
    let mut seen = BTreeSet::new();
    let mut out = Vec::with_capacity(levels.len());
    for lvl in levels {
        if seen.insert(lvl.price) {
            out.push(lvl);
        }
    }
    out
}

fn arb_decimal_parts() -> impl Strategy<Value = (u128, u8)> {
    prop_oneof![
        // General full-domain values across all allowed scales.
        (any::<u128>(), 0u8..=MAX_SCALE),
        // Small & zero-heavy values with trailing zeros.
        (0u128..=1_000_000u128, 0u8..=8u8),
        // Boundary values near u128::MAX.
        ((u128::MAX - 10_000)..=u128::MAX, 0u8..=MAX_SCALE),
    ]
}

fn arb_price() -> impl Strategy<Value = Price> {
    (1u128..=50_000_000u128, 0u8..=6u8).prop_map(|(m, s)| {
        let d = Decimal::from_parts(m, s).expect("valid scale");
        Price::new(d).expect("non-zero price")
    })
}

fn arb_positive_qty() -> impl Strategy<Value = Quantity> {
    (1u128..=50_000_000u128, 0u8..=8u8).prop_map(|(m, s)| {
        let d = Decimal::from_parts(m, s).expect("valid scale");
        Quantity::new(d)
    })
}

fn arb_delta_qty() -> impl Strategy<Value = Quantity> {
    prop_oneof![
        // 25% deletions (zero quantity).
        1 => (0u8..=8u8).prop_map(|s| Quantity::new(Decimal::from_parts(0, s).unwrap())),
        // 75% positive updates.
        3 => arb_positive_qty(),
    ]
}

fn arb_snapshot_level() -> impl Strategy<Value = Level> {
    (arb_price(), arb_positive_qty()).prop_map(|(p, q)| Level::new(p, q))
}

fn arb_unique_snapshot_side(max_len: usize) -> impl Strategy<Value = Vec<Level>> {
    prop::collection::vec(arb_snapshot_level(), 0..=max_len).prop_map(dedup_snapshot_levels)
}

fn arb_delta_level() -> impl Strategy<Value = Level> {
    (arb_price(), arb_delta_qty()).prop_map(|(p, q)| Level::new(p, q))
}

#[derive(Debug, Clone)]
enum FuzzOp {
    Connect {
        dt_ms: i64,
    },
    Disconnect {
        dt_ms: i64,
    },
    RequestResync {
        dt_ms: i64,
    },
    Tick {
        dt_ms: i64,
    },
    ValidSnapshot {
        dt_ms: i64,
        wrong_symbol: bool,
        crossed: bool,
        corrupt_crc: bool,
        bid_cents: u128,
    },
    Delta {
        dt_ms: i64,
        wrong_symbol: bool,
        crossed: bool,
        corrupt_crc: bool,
        qty_units: u128,
    },
}

fn arb_fuzz_op() -> impl Strategy<Value = FuzzOp> {
    prop_oneof![
        2 => (-500i64..=10_000i64).prop_map(|dt_ms| FuzzOp::Connect { dt_ms }),
        2 => (-500i64..=10_000i64).prop_map(|dt_ms| FuzzOp::Disconnect { dt_ms }),
        3 => (-500i64..=10_000i64).prop_map(|dt_ms| FuzzOp::RequestResync { dt_ms }),
        3 => (-2_000i64..=12_000i64).prop_map(|dt_ms| FuzzOp::Tick { dt_ms }),
        4 => (
            -500i64..=10_000i64,
            any::<bool>(),
            any::<bool>(),
            any::<bool>(),
            100_000u128..=900_000u128,
        )
            .prop_map(|(dt_ms, wrong_symbol, crossed, corrupt_crc, bid_cents)| {
                FuzzOp::ValidSnapshot {
                    dt_ms,
                    wrong_symbol,
                    crossed,
                    corrupt_crc,
                    bid_cents,
                }
            }),
        6 => (
            -500i64..=10_000i64,
            any::<bool>(),
            any::<bool>(),
            any::<bool>(),
            10_000u128..=900_000_000u128,
        )
            .prop_map(|(dt_ms, wrong_symbol, crossed, corrupt_crc, qty_units)| {
                FuzzOp::Delta {
                    dt_ms,
                    wrong_symbol,
                    crossed,
                    corrupt_crc,
                    qty_units,
                }
            }),
    ]
}

fn materialize_fuzz_events(ops: &[FuzzOp]) -> Vec<EngineEvent> {
    let btc = Symbol::parse("BTC/USD").unwrap();
    let eth = Symbol::parse("ETH/USD").unwrap();
    let mut shadow = OrderBook::new(btc.clone(), Some(10)).unwrap();
    let mut current_ns: u64 = 10_000_000_000;
    let mut events = Vec::with_capacity(ops.len());

    for op in ops {
        let advance = |base: u64, dt_ms: i64| -> u64 {
            let delta_ns = dt_ms.saturating_mul(1_000_000);
            if delta_ns >= 0 {
                base.saturating_add(delta_ns as u64)
            } else {
                base.saturating_sub(delta_ns.unsigned_abs())
            }
        };

        match *op {
            FuzzOp::Connect { dt_ms } => {
                current_ns = advance(current_ns, dt_ms);
                events.push(EngineEvent::Connect {
                    at: ReceiptTimeNs::new(current_ns),
                });
            }
            FuzzOp::Disconnect { dt_ms } => {
                current_ns = advance(current_ns, dt_ms);
                events.push(EngineEvent::Disconnect {
                    at: ReceiptTimeNs::new(current_ns),
                    reason: "fuzz_disconnect".to_owned(),
                });
            }
            FuzzOp::RequestResync { dt_ms } => {
                current_ns = advance(current_ns, dt_ms);
                events.push(EngineEvent::RequestResync {
                    at: ReceiptTimeNs::new(current_ns),
                });
            }
            FuzzOp::Tick { dt_ms } => {
                let tick_ns = advance(current_ns, dt_ms);
                if dt_ms >= 0 {
                    current_ns = tick_ns;
                }
                events.push(EngineEvent::Tick {
                    now: ReceiptTimeNs::new(tick_ns),
                });
            }
            FuzzOp::ValidSnapshot {
                dt_ms,
                wrong_symbol,
                crossed,
                corrupt_crc,
                bid_cents,
            } => {
                let snap_ns = advance(current_ns, dt_ms);
                if dt_ms >= 0 {
                    current_ns = snap_ns;
                }
                let ask_cents = if crossed { bid_cents } else { bid_cents + 50 };
                let bid = Level::new(
                    Price::new(Decimal::from_parts(bid_cents, 2).unwrap()).unwrap(),
                    Quantity::new(Decimal::from_parts(100_000_000, 8).unwrap()),
                );
                let ask = Level::new(
                    Price::new(Decimal::from_parts(ask_cents, 2).unwrap()).unwrap(),
                    Quantity::new(Decimal::from_parts(200_000_000, 8).unwrap()),
                );
                let mut snap_book = OrderBook::new(btc.clone(), Some(10)).unwrap();
                snap_book.apply_snapshot([bid], [ask]).unwrap();
                let mut crc = kraken_crc32(&snap_book);
                if corrupt_crc {
                    crc ^= 0x0001_0001;
                }
                if !wrong_symbol && !crossed && !corrupt_crc {
                    shadow = snap_book;
                }
                events.push(EngineEvent::Snapshot {
                    symbol: if wrong_symbol {
                        eth.clone()
                    } else {
                        btc.clone()
                    },
                    timestamps: EventTimestamps::new(
                        ExchangeTimeNs::new(snap_ns.saturating_sub(1_000_000)),
                        ReceiptTimeNs::new(snap_ns),
                    ),
                    bids: vec![bid],
                    asks: vec![ask],
                    checksum: crc,
                });
            }
            FuzzOp::Delta {
                dt_ms,
                wrong_symbol,
                crossed,
                corrupt_crc,
                qty_units,
            } => {
                let delta_ns = advance(current_ns, dt_ms);
                if dt_ms >= 0 {
                    current_ns = delta_ns;
                }
                let bid_price = if crossed {
                    shadow
                        .best_ask()
                        .map(|a| {
                            Price::new(
                                Decimal::from_parts(a.price.as_decimal().mantissa() + 10, 2)
                                    .unwrap(),
                            )
                            .unwrap()
                        })
                        .unwrap_or_else(|| Price::parse("95001.00").unwrap())
                } else {
                    shadow
                        .best_bid()
                        .map(|b| b.price)
                        .unwrap_or_else(|| Price::parse("95000.00").unwrap())
                };
                let lvl = Level::new(
                    bid_price,
                    Quantity::new(Decimal::from_parts(qty_units, 8).unwrap()),
                );
                let mut probe = shadow.clone();
                probe.apply_delta([lvl], std::iter::empty());
                let mut crc = kraken_crc32(&probe);
                if corrupt_crc {
                    crc ^= 0x0000_FFFF;
                }
                if !wrong_symbol && !crossed && !corrupt_crc && !shadow.is_empty() {
                    shadow = probe;
                }
                events.push(EngineEvent::Delta {
                    symbol: if wrong_symbol {
                        eth.clone()
                    } else {
                        btc.clone()
                    },
                    timestamps: EventTimestamps::new(
                        ExchangeTimeNs::new(delta_ns.saturating_sub(1_000_000)),
                        ReceiptTimeNs::new(delta_ns),
                    ),
                    bids: vec![lvl],
                    asks: Vec::new(),
                    checksum: crc,
                });
            }
        }
    }

    events
}

#[derive(Debug, Clone, Copy)]
enum CutChoice {
    FirstByte,
    LastHeaderByte,
    HeaderBoundary,
    LastPayloadByte,
    InteriorPermille(u64),
}

fn arb_cut_choice() -> impl Strategy<Value = CutChoice> {
    prop_oneof![
        1 => Just(CutChoice::FirstByte),
        1 => Just(CutChoice::LastHeaderByte),
        1 => Just(CutChoice::HeaderBoundary),
        1 => Just(CutChoice::LastPayloadByte),
        4 => (1u64..=999u64).prop_map(CutChoice::InteriorPermille),
    ]
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]

    #[test]
    fn decimal_display_round_trip_preserves_exact_scale_and_mantissa(
        (m, s) in arb_decimal_parts()
    ) {
        let dec = Decimal::from_parts(m, s).unwrap();
        let formatted = dec.to_string();
        let reparsed = Decimal::parse(&formatted).unwrap();
        prop_assert_eq!(reparsed.mantissa(), m);
        prop_assert_eq!(reparsed.scale(), s);
        prop_assert_eq!(reparsed.to_string(), formatted);
    }

    #[test]
    fn decimal_ordering_equality_and_hash_coherence(
        (a_m, a_s) in arb_decimal_parts(),
        (b_m, b_s) in arb_decimal_parts(),
        extra_scale in 0u8..=6u8,
    ) {
        let a = Decimal::from_parts(a_m, a_s).unwrap();
        let b = Decimal::from_parts(b_m, b_s).unwrap();

        let expected = independent_decimal_cmp(a_m, a_s, b_m, b_s);
        prop_assert_eq!(a.cmp(&b), expected);
        prop_assert_eq!(b.cmp(&a), expected.reverse());
        prop_assert_eq!(a == b, expected == Ordering::Equal);
        if a == b {
            prop_assert_eq!(hash_decimal(a), hash_decimal(b));
        }

        // Explicitly verify trailing-zero rescaled twin has equal value and identical hash.
        if a_s + extra_scale <= MAX_SCALE
            && let Some(scaled_m) = a_m.checked_mul(pow10_u128(extra_scale))
        {
            let twin = Decimal::from_parts(scaled_m, a_s + extra_scale).unwrap();
            prop_assert_eq!(a, twin);
            prop_assert_eq!(a.cmp(&twin), Ordering::Equal);
            prop_assert_eq!(hash_decimal(a), hash_decimal(twin));
        }
    }

    #[test]
    fn decimal_checked_add_and_sub_algebra(
        (a_m, a_s) in (0u128..=1_000_000_000_000u128, 0u8..=8u8),
        (b_m, b_s) in (0u128..=1_000_000_000_000u128, 0u8..=8u8),
    ) {
        let a = Decimal::from_parts(a_m, a_s).unwrap();
        let b = Decimal::from_parts(b_m, b_s).unwrap();

        // Bounded domain (<= 1e12, scale <= 8 => rescaled <= 1e20 << u128::MAX) must never overflow.
        let ab = a.checked_add(b).expect("bounded addition must succeed");
        let ba = b.checked_add(a).expect("bounded addition must succeed");
        prop_assert_eq!(ab, ba);
        prop_assert_eq!(ab.scale(), a_s.max(b_s));
        prop_assert_eq!(ab.checked_sub(b), Some(a));
        prop_assert_eq!(ab.checked_sub(a), Some(b));

        if a < b {
            prop_assert!(a.checked_sub(b).is_none());
        } else {
            let diff = a.checked_sub(b).unwrap();
            prop_assert_eq!(diff.checked_add(b), Some(a));
        }
    }

    #[test]
    fn order_book_ordering_depth_zero_deletion_and_spread_invariants(
        max_depth in prop_oneof![Just(None), (1usize..=12usize).prop_map(Some)],
        snap_bids in arb_unique_snapshot_side(16),
        snap_asks in arb_unique_snapshot_side(16),
        deltas in prop::collection::vec(
            (
                prop::collection::vec(arb_delta_level(), 0..=6),
                prop::collection::vec(arb_delta_level(), 0..=6),
            ),
            0..=10,
        ),
    ) {
        let sym = Symbol::parse("BTC/USD").unwrap();
        let mut book = OrderBook::new(sym, max_depth).unwrap();
        book.apply_snapshot(snap_bids, snap_asks).unwrap();

        let assert_book_invariants = |b: &OrderBook| -> Result<(), TestCaseError> {
            let bids: Vec<Level> = b.bids().copied().collect();
            let asks: Vec<Level> = b.asks().copied().collect();

            for w in bids.windows(2) {
                prop_assert!(w[0].price > w[1].price, "bids must be strictly descending");
            }
            for w in asks.windows(2) {
                prop_assert!(w[0].price < w[1].price, "asks must be strictly ascending");
            }
            for lvl in bids.iter().chain(asks.iter()) {
                prop_assert!(!lvl.qty.is_zero(), "zero-qty level leaked into book");
            }
            if let Some(limit) = max_depth {
                prop_assert!(b.bid_depth() <= limit);
                prop_assert!(b.ask_depth() <= limit);
            }
            let expected_crossed = matches!(
                (b.best_bid(), b.best_ask()),
                (Some(bb), Some(ba)) if bb.price >= ba.price
            );
            prop_assert_eq!(b.is_crossed(), expected_crossed);

            // Documented spread contract: defined (`Some(ask - bid)`) whenever `best_bid <= best_ask`
            // (including `Some(0)` on locked books), `None` on inverted books or missing sides.
            match (b.best_bid(), b.best_ask()) {
                (Some(bb), Some(ba)) if bb.price <= ba.price => {
                    let expected_spread = ba.price.as_decimal().checked_sub(bb.price.as_decimal());
                    prop_assert_eq!(b.spread(), expected_spread);
                }
                _ => prop_assert!(b.spread().is_none()),
            }
            Ok(())
        };

        assert_book_invariants(&book)?;
        for (db, da) in deltas {
            book.apply_delta(db, da);
            assert_book_invariants(&book)?;
        }
    }

    #[test]
    fn compact_order_book_is_strictly_equivalent_to_btree_order_book(
        max_depth in prop_oneof![Just(None), (1usize..=12usize).prop_map(Some)],
        snap_bids in arb_unique_snapshot_side(16),
        snap_asks in arb_unique_snapshot_side(16),
        deltas in prop::collection::vec(
            (
                prop::collection::vec(arb_delta_level(), 0..=6),
                prop::collection::vec(arb_delta_level(), 0..=6),
            ),
            0..=10,
        ),
    ) {
        let sym = Symbol::parse("BTC/USD").unwrap();
        let mut baseline = OrderBook::new(sym.clone(), max_depth).unwrap();
        let mut compact = CompactOrderBook::new(sym, max_depth).unwrap();

        baseline.apply_snapshot(snap_bids.iter().copied(), snap_asks.iter().copied()).unwrap();
        compact.apply_snapshot(snap_bids, snap_asks).unwrap();

        prop_assert!(compact.matches_order_book(&baseline));
        prop_assert_eq!(compact.kraken_crc32(), kraken_crc32(&baseline));
        prop_assert_eq!(compact.spread(), baseline.spread());
        prop_assert_eq!(compact.is_crossed(), baseline.is_crossed());

        for (db, da) in deltas {
            baseline.apply_delta(db.iter().copied(), da.iter().copied());
            compact.apply_delta(db, da);
            prop_assert!(compact.matches_order_book(&baseline));
            prop_assert_eq!(compact.kraken_crc32(), kraken_crc32(&baseline));
            prop_assert_eq!(compact.spread(), baseline.spread());
            prop_assert_eq!(compact.is_crossed(), baseline.is_crossed());
        }
    }

    #[test]
    fn kraken_value_and_typed_parsers_are_strictly_equivalent_across_generated_wire_corpora(
        seed in any::<u64>(),
        depth in prop_oneof![Just(1usize), Just(5usize), Just(10usize), Just(25usize)],
    ) {
        let sym = Symbol::parse("BTC/USD").unwrap();
        let frames = generate_kraken_wire_corpus(&sym, depth, 12, seed).unwrap();
        for raw in &frames {
            let a = parse_kraken_v2_value(raw).unwrap();
            let b = parse_kraken_v2_typed(raw).unwrap();
            prop_assert_eq!(a, b);
        }
    }

    #[test]
    fn order_book_locked_book_and_duplicate_snapshot_atomicity(
        price_cents in 1u128..=10_000_000u128,
        extra_scale in 1u8..=4u8,
    ) {
        let sym = Symbol::parse("BTC/USD").unwrap();
        let mut book = OrderBook::new(sym, Some(10)).unwrap();

        // Explicit locked book: equal best bid and ask -> is_crossed() == true and spread() == Some(0).
        let locked_price = Price::new(Decimal::from_parts(price_cents, 2).unwrap()).unwrap();
        let qty = Quantity::parse("1.50000000").unwrap();
        book.apply_snapshot([Level::new(locked_price, qty)], [Level::new(locked_price, qty)])
            .unwrap();
        prop_assert!(book.is_crossed());
        prop_assert_eq!(book.spread(), Some(Decimal::ZERO));

        // Duplicate numerically equal price with different scale (e.g. "100.00" vs "100.0000")
        // on EITHER side must be rejected atomically without mutating the prior book.
        // Use distinguishable replacement prices/quantities so any partial overwrite is caught.
        let before = book.clone();
        let alt_price_cents = price_cents.saturating_add(77);
        let alt_price = Price::new(Decimal::from_parts(alt_price_cents, 2).unwrap()).unwrap();
        let alt_qty = Quantity::parse("9.87654321").unwrap();
        let dup_dec = Decimal::from_parts(
            alt_price_cents * pow10_u128(extra_scale),
            2 + extra_scale,
        )
        .unwrap();
        let dup_price = Price::new(dup_dec).unwrap();

        let bid_dup_err = book.apply_snapshot(
            [Level::new(alt_price, alt_qty), Level::new(dup_price, alt_qty)],
            [Level::new(alt_price, alt_qty)],
        );
        prop_assert!(bid_dup_err.is_err());
        prop_assert_eq!(&book, &before);

        let ask_dup_err = book.apply_snapshot(
            [Level::new(alt_price, alt_qty)],
            [Level::new(alt_price, alt_qty), Level::new(dup_price, alt_qty)],
        );
        prop_assert!(ask_dup_err.is_err());
        prop_assert_eq!(book, before);
    }

    #[test]
    fn kraken_crc32_streaming_matches_textbook_reference_and_ignores_depth_beyond_ten(
        bids in arb_unique_snapshot_side(18),
        asks in arb_unique_snapshot_side(18),
    ) {
        let sym = Symbol::parse("BTC/USD").unwrap();
        let mut book = OrderBook::new(sym, None).unwrap();
        book.apply_snapshot(bids, asks).unwrap();

        let ref_payload = textbook_kraken_payload(&book);
        let ref_crc = crc32fast::hash(ref_payload.as_bytes());
        prop_assert_eq!(kraken_checksum_payload(&book), ref_payload);
        prop_assert_eq!(kraken_crc32(&book), ref_crc);

        // Appending a bid strictly worse than the 10th bid (if >= 10 bids exist) must not change CRC32.
        if book.bid_depth() >= 10 {
            let lowest_bid = book.bids().last().unwrap().price.as_decimal();
            if let Some(worse_dec) = lowest_bid.checked_sub(Decimal::parse("0.000001").unwrap())
                && let Ok(worse_price) = Price::new(worse_dec)
            {
                let mut extended = book.clone();
                let worse_lvl = Level::new(worse_price, Quantity::parse("1.2345").unwrap());
                extended.apply_delta([worse_lvl], std::iter::empty());
                prop_assert_eq!(kraken_crc32(&extended), ref_crc);
            }
        }
    }

    #[test]
    fn book_engine_enforces_zero_quotes_outside_live_monotonicity_and_deterministic_replay(
        ops in prop::collection::vec(arb_fuzz_op(), 1..=32),
    ) {
        let events = materialize_fuzz_events(&ops);
        let cfg = EngineConfig::new(
            Symbol::parse("BTC/USD").unwrap(),
            Some(10),
            Duration::from_secs(5),
        );

        let mut engine = BookEngine::new(cfg.clone()).unwrap();
        // Independently track the monotonic receipt high-water mark so we verify
        // backwards Tick and stale-Snapshot rejection directly against the state machine.
        let mut observed_high_water: Option<ReceiptTimeNs> = None;

        for ev in &events {
            let prior_state = engine.state().clone();
            let prior_hw = observed_high_water;
            let outcome = engine.process(ev.clone());

            // Hard safety invariant: quotes may ONLY be emitted while Live.
            if !outcome.state.is_live() {
                prop_assert!(
                    outcome.emitted_quote.is_none(),
                    "quote emitted while non-Live: {:?}",
                    outcome.state
                );
                prop_assert!(
                    engine.current_quote().is_none(),
                    "current_quote available while non-Live: {:?}",
                    outcome.state
                );
            }
            if matches!(
                outcome.state,
                HealthState::Disconnected | HealthState::Invalidated(_)
            ) {
                prop_assert!(
                    engine.book().is_empty(),
                    "book was not cleared on {:?}",
                    outcome.state
                );
            }
            if let Some(ref q) = outcome.emitted_quote {
                prop_assert!(outcome.state.is_live());
                prop_assert_eq!(engine.current_quote(), Some(q));
                prop_assert!(!engine.book().is_crossed());
            }

            // Independent monotonicity checks:
            match ev {
                EngineEvent::Tick { now } => {
                    if prior_state.is_live()
                        && let Some(hw) = prior_hw
                        && *now < hw
                    {
                        prop_assert!(
                            matches!(
                                outcome.state,
                                HealthState::Invalidated(
                                    InvalidationReason::NonMonotonicReceiptTime { .. }
                                )
                            ),
                            "backwards Tick while Live must invalidate with NonMonotonicReceiptTime, got {:?}",
                            outcome.state
                        );
                    }
                    if prior_state.is_live()
                        && outcome.state.is_live()
                        && prior_hw.is_none_or(|hw| *now > hw)
                    {
                        observed_high_water = Some(*now);
                    }
                }
                EngineEvent::Snapshot { timestamps, .. } => {
                    if matches!(prior_state, HealthState::Syncing | HealthState::Resyncing)
                        && let Some(hw) = prior_hw
                        && timestamps.receipt < hw
                    {
                        prop_assert!(
                            !outcome.state.is_live() && outcome.emitted_quote.is_none(),
                            "stale Snapshot predating high-water mark restored Live: {:?}",
                            outcome.state
                        );
                    }
                    if outcome.state.is_live()
                        && prior_hw.is_none_or(|hw| timestamps.receipt > hw)
                    {
                        observed_high_water = Some(timestamps.receipt);
                    }
                }
                EngineEvent::Connect { at } => {
                    if matches!(prior_state, HealthState::Disconnected) {
                        observed_high_water = Some(*at);
                    }
                }
                EngineEvent::Disconnect { .. } => {
                    observed_high_water = None;
                }
                EngineEvent::RequestResync { at } => {
                    if !matches!(prior_state, HealthState::Disconnected)
                        && prior_hw.is_none_or(|hw| *at > hw)
                    {
                        observed_high_water = Some(*at);
                    }
                }
                EngineEvent::Delta { timestamps, .. } => {
                    if prior_state.is_live()
                        && let Some(hw) = prior_hw
                        && timestamps.receipt < hw
                    {
                        prop_assert!(
                            !outcome.state.is_live() && outcome.emitted_quote.is_none(),
                            "backwards Delta while Live must invalidate without emitting, got {:?}",
                            outcome.state
                        );
                    }
                    if prior_state.is_live()
                        && outcome.state.is_live()
                        && prior_hw.is_none_or(|hw| timestamps.receipt > hw)
                    {
                        observed_high_water = Some(timestamps.receipt);
                    }
                }
            }
        }

        // Double replay must be bit-identical with zero non-live leaks.
        let report_a = replay_events(cfg.clone(), events.clone()).unwrap();
        let report_b = replay_events(cfg, events).unwrap();
        prop_assert_eq!(&report_a, &report_b);
        prop_assert_eq!(report_a.trace_sha256, report_b.trace_sha256);
        prop_assert_eq!(report_a.stats.non_live_quotes_emitted, 0);
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(24))]

    #[test]
    fn journal_round_trip_arbitrary_torn_tail_recovery_and_tamper_rejection(
        seed in any::<u64>(),
        delta_count in 1usize..=5usize,
        cut_choice in arb_cut_choice(),
    ) {
        let sym = Symbol::parse("BTC/USD").unwrap();
        let all_events = bookguard_core::generate_clean_events(&sym, seed, Some(10), delta_count + 1).unwrap();
        let committed = &all_events[..all_events.len() - 1];
        let trailing = all_events.last().unwrap();

        let tmp = TempDirGuard::new("journal");
        let jpath = tmp.path.join("prop.bgj");

        let (committed_bytes, trailing_frame_len) = {
            let mut writer = JournalWriter::create_new(&jpath, SyncMode::AlwaysFsync).unwrap();
            for ev in committed {
                writer.append_event(ev).unwrap();
            }
            let committed_bytes = writer.bytes_written();
            let receipt = writer.append_event(trailing).unwrap();
            (committed_bytes, receipt.frame_bytes)
        };

        let cut = match cut_choice {
            CutChoice::FirstByte => 1,
            CutChoice::LastHeaderByte => (FRAME_HEADER_LEN - 1) as u64,
            CutChoice::HeaderBoundary => FRAME_HEADER_LEN as u64,
            CutChoice::LastPayloadByte => trailing_frame_len - 1,
            CutChoice::InteriorPermille(p) => {
                ((trailing_frame_len - 1) * p / 1000).clamp(1, trailing_frame_len - 1)
            }
        };

        let full_bytes = fs::read(&jpath).unwrap();
        let expected_committed = full_bytes[..committed_bytes as usize].to_vec();
        let expected_quarantine = full_bytes[committed_bytes as usize..(committed_bytes + cut) as usize].to_vec();

        {
            let f = OpenOptions::new().write(true).open(&jpath).unwrap();
            f.set_len(committed_bytes + cut).unwrap();
            f.sync_all().unwrap();
        }

        // Strict scan must classify as TornTail without corrupting committed frames.
        let torn_bytes = fs::read(&jpath).unwrap();
        let scan = scan_journal_bytes(&torn_bytes).unwrap();
        prop_assert!(scan.torn_tail.is_some());
        prop_assert_eq!(scan.valid_bytes, committed_bytes);
        prop_assert_eq!(scan.frames.len(), committed.len());
        prop_assert!(matches!(
            read_journal_strict(&jpath),
            Err(JournalError::TornTailUnrecovered(_))
        ));

        // Quarantine-before-truncate recovery restores exact committed prefix byte-for-byte.
        let report = recover_journal(&jpath).unwrap();
        prop_assert_eq!(report.valid_frames, committed.len() as u64);
        prop_assert_eq!(report.valid_bytes, committed_bytes);
        prop_assert_eq!(report.truncated_bytes, cut);
        let qbytes = fs::read(report.quarantine_path.as_ref().unwrap()).unwrap();
        prop_assert_eq!(qbytes, expected_quarantine);
        prop_assert_eq!(fs::read(&jpath).unwrap(), expected_committed);

        let recovered_frames = read_journal_strict(&jpath).unwrap();
        let expected_records: Vec<JournalRecord> = committed.iter().map(JournalRecord::from_event).collect();
        let actual_records: Vec<JournalRecord> = recovered_frames.into_iter().map(|f| f.record).collect();
        prop_assert_eq!(actual_records, expected_records);

        // Manifest verification succeeds on clean journal and rejects any single-byte tamper
        // specifically with `JournalError::ManifestMismatch`.
        let manifest = SessionManifest::from_journal(&jpath, &sym, Some(10)).unwrap();
        prop_assert!(manifest.verify_and_read_journal(&jpath).is_ok());

        let mut tampered = fs::read(&jpath).unwrap();
        let tamper_idx = (seed as usize) % tampered.len();
        tampered[tamper_idx] ^= 0x01;
        fs::write(&jpath, &tampered).unwrap();
        let tamper_res = manifest.verify_journal(&jpath);
        let is_mismatch = matches!(tamper_res, Err(JournalError::ManifestMismatch { .. }));
        prop_assert!(is_mismatch, "expected ManifestMismatch, got {:?}", tamper_res);
    }

    #[test]
    fn fault_injector_all_six_modes_detect_recover_and_reproduce_across_configs(
        seed in any::<u64>(),
        mode_idx in 0usize..FaultMode::ALL.len(),
        depth in prop_oneof![Just(Some(1)), Just(Some(3)), Just(Some(10)), Just(Some(25)), Just(None)],
        staleness_ms in prop_oneof![Just(0u64), Just(300u64), Just(5_000u64)],
    ) {
        let mode = FaultMode::ALL[mode_idx];
        let sym = Symbol::parse("BTC/USD").unwrap();
        let spec = FaultSpec {
            mode,
            seed,
            symbol: sym,
            max_depth: depth,
            max_staleness: Duration::from_millis(staleness_ms),
        };

        let run_a = run_fault_scenario(&spec).unwrap();
        let run_b = run_fault_scenario(&spec).unwrap();

        prop_assert_eq!(&run_a, &run_b);
        prop_assert!(run_a.detected, "mode {} failed to detect for seed {}", mode, seed);
        prop_assert!(run_a.recovered, "mode {} failed to recover for seed {}", mode, seed);
        prop_assert!(run_a.double_replay_identical);
        prop_assert!(run_a.passed);
        prop_assert_eq!(run_a.replay.stats.non_live_quotes_emitted, 0);
        prop_assert_eq!(run_a.replay.final_state.as_str(), "Live");

        // Independently verify each mode triggered its exact expected cause and sequence.
        match mode {
            FaultMode::DroppedDelta | FaultMode::ReorderedDelta | FaultMode::CorruptedChecksum => {
                let inv = run_a.replay.first_invalidation.as_ref().unwrap();
                prop_assert_eq!(inv.seq, 4);
                prop_assert!(inv.cause.starts_with("checksum_mismatch("));
                prop_assert_eq!(run_a.replay.stats.invalidations, 1);
                prop_assert_eq!(run_a.replay.stats.resyncs_completed, 1);
            }
            FaultMode::CrossedBook => {
                let inv = run_a.replay.first_invalidation.as_ref().unwrap();
                prop_assert_eq!(inv.seq, 4);
                prop_assert!(inv.cause.starts_with("crossed_book("));
                prop_assert_eq!(run_a.replay.stats.checksum_mismatches, 0);
                prop_assert_eq!(run_a.replay.stats.crossed_books, 1);
                prop_assert_eq!(run_a.replay.stats.resyncs_completed, 1);
            }
            FaultMode::StaleFeed => {
                let inv = run_a.replay.first_invalidation.as_ref().unwrap();
                prop_assert_eq!(inv.seq, 5);
                prop_assert!(inv.cause.starts_with("stale_feed("));
                prop_assert_eq!(run_a.replay.stats.stale_events, 1);
                prop_assert_eq!(run_a.replay.stats.resyncs_completed, 1);
            }
            FaultMode::TornJournal => {
                let jr = run_a.journal_recovery.as_ref().unwrap();
                prop_assert!(jr.strict_read_rejected);
                prop_assert!(jr.quarantine_exact_match);
                prop_assert!(jr.committed_prefix_exact_match);
                prop_assert!(jr.manifest_verified);
                prop_assert_eq!(jr.recovered_frames, jr.committed_frames_before_crash);
            }
        }
    }
}
