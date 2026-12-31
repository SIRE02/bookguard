# P04 · Live Kraken WS v2 Adapter & Hot-Path Benchmarks

Does live ingestion continuously verify real Kraken CRC32 checksums, and do offline benchmarks cleanly quantify baseline vs. optimized throughput, p50/p99/p99.9 latency, and memory?

| Job | Proposed branch | Depends on | Evidence required |
|---|---|---|---|
| **B-0013 · Implement Kraken WS v2 wire parser and isolated live adapter crate** | `b-0013-kraken-live-adapter` | `B-0012` (`v0.2.0`) | Pure-sync Kraken WS v2 parser (`crates/bookguard-core/src/kraken.rs`, both `Value` baseline and borrowed `&RawValue` typed paths + RFC3339 parser), isolated async crate `crates/bookguard-live` (`#![forbid(unsafe_code)]`, read-only public feed, automatic resync on `Invalidated`, optional `.bgj` capture), offline loopback WS integration tests + opt-in `#[ignore]` live smoke test, workspace at `0.3.0-dev` |
| **B-0014 · Implement compact fixed-depth book and reproducible A/B hot-path benchmarks** | `b-0014-compact-book-benchmarks` | `B-0013` | Pure-safe `CompactOrderBook` (`crates/bookguard-core/src/fast_book.rs`) proven equivalent to `OrderBook` via unit + `proptest` suites, plus interleaved A/B benchmark harness (`crates/bookguard-core/src/bench_harness.rs` + `benches/hot_path.rs`) quantifying Baseline (`BTreeMap` + `Value`) vs. Optimized (`CompactOrderBook` + typed `&RawValue`) throughput, p50/p95/p99/p99.9 latency, and static/structural footprint |
| **B-0015 · Wire bookguard live & bench CLI, run live check & Astra 6.3 review, close P04** | `b-0015-live-bench-cli-closure` | `B-0014` | `bookguard live` (strictly opt-in read-only public feed) and `bookguard bench` (100% offline reproducible A/B report) CLI commands, CLI integration tests, live Kraken WS v2 verification summary (zero raw capture committed), `--release` benchmark table, Astra 6.3 critical review of `kraken.rs` + `fast_book.rs` + `bench_harness.rs` + `bookguard-live`, and `v0.3.0` readiness docs |

## Scope and acceptance checks

### `B-0013` · Kraken WS v2 wire parser and isolated live adapter
- **Owned files:** `docs/phases/P04-live-adapter-benchmarks.md`, `PLAN.md`, `Cargo.toml`, `Cargo.lock`, `crates/bookguard-core/src/kraken.rs`, `crates/bookguard-core/src/lib.rs`, `crates/bookguard-live/`.
- **Required behaviour:**
  - `bookguard-core` stays strictly synchronous, deterministic, and zero-network (`kraken.rs` parses raw JSON strings only).
  - Exact trailing-zero preservation on Kraken WS v2 JSON numeric prices/quantities (`{"price": 95000.10, "qty": 1.25000000}`) in BOTH `parse_kraken_v2_value` (`serde_json::Value` + `arbitrary_precision`) and `parse_kraken_v2_typed` (`&serde_json::value::RawValue`).
  - `crates/bookguard-live` isolates all async networking (`tokio`, `tokio-tungstenite`, `futures-util`), connects read-only and unauthenticated to `wss://ws.kraken.com/v2` (configurable URL for offline loopback tests), enforces `BookEngine` invariants (zero quotes emitted outside `Live`), automatically sends `unsubscribe` + `subscribe` on `Invalidated(_)`, and supports optional opt-in binary `.bgj` capture + `SessionManifest`.
  - Default `cargo test --workspace --locked --offline` runs strictly offline (using a local loopback TCP WebSocket server on `127.0.0.1:0`); real `wss://ws.kraken.com/v2` smoke test is marked `#[ignore]`.

### `B-0014` · Compact fixed-depth book and reproducible A/B hot-path benchmarks
- **Owned files:** `crates/bookguard-core/src/fast_book.rs`, `crates/bookguard-core/src/bench_harness.rs`, `crates/bookguard-core/src/lib.rs`, `crates/bookguard-core/benches/hot_path.rs`, `crates/bookguard-core/tests/proptest_invariants.rs`, `crates/bookguard-core/Cargo.toml`.
- **Required behaviour:**
  - `CompactOrderBook` (`#![forbid(unsafe_code)]`) maintains sorted contiguous levels with pre-allocated capacity, post-batch depth truncation, exact scale refresh, zero-quantity deletion, spread, crossed-book detection, and streaming Kraken WS v2 CRC32 — 100% behaviorally identical to `OrderBook` (verified via randomized `proptest`).
  - Fair interleaved A/B benchmark harness (`ABBA` round order after warmup, `std::hint::black_box` on inputs and outputs, equality-verified CRC32 + top-of-book digests proving identical work with zero DCE, per-message latency percentiles p50/p95/p99/p99.9/max, throughput `msgs/sec`, and honest static/structural memory metrics).

### `B-0015` · Live & bench CLI, live verification, Astra 6.3 review, and P04 closure
- **Owned files:** `crates/bookguard-cli/`, `README.md`, `PLAN.md`, `CHANGELOG.md`, `docs/phases/P04-live-adapter-benchmarks.md`.
- **Required behaviour:**
  - `bookguard bench` runs 100% offline with `--messages`, `--warmup`, `--rounds`, `--seed`, `--json`, `--help`.
  - `bookguard live` is strictly opt-in, read-only, unauthenticated (`--symbol`, `--depth`, `--stale-ms`, `--max-messages`, `--duration-secs`, `--capture-journal`, `--manifest`, `--url`, `--json`, `--help`), never stores credentials or places orders.
  - Mandatory narrow read-only `codex` / `gpt-6.3-astra` (`reasoningEffort=high`) audit of Kraken wire parsing parity, `CompactOrderBook` equivalence, benchmark methodology fairness, and live adapter safety invariants before closing `P04`.

## P04 Outcome (`B-0013`–`B-0015` — Verified, `v0.3.0` Release-Ready)

- **Kraken WS v2 Wire Parser & Isolated Async Live Adapter (`B-0013`):**
  - Pure-sync `crates/bookguard-core/src/kraken.rs` implements strict RFC3339 UTC timestamp parsing, `req_id`-tagged subscribe/unsubscribe builders, and two contract-identical parsers (`parse_kraken_v2_value` via `serde_json::Value` + `arbitrary_precision`, and `parse_kraken_v2_typed` / `parse_kraken_v2_typed_into` via streaming borrowed `&RawValue` visitors with `Cow<'de, str>` keys and escaped-string fallback), preserving exact trailing zeros on Kraken WS v2 JSON numbers.
  - Isolated async crate `crates/bookguard-live` (`#![forbid(unsafe_code)]`, read-only unauthenticated public feed only) wraps `tokio` + `tokio-tungstenite` (`native-tls`), enforces an explicit 4-phase `SubscriptionPhase` machine (`AwaitingInitialSubAck` → `Subscribed` → `AwaitingUnsubAck` → `AwaitingResubAck`) with strict `req_id` correlation, fails closed on malformed wire frames (recording `RequestResync` prior to retry-budget checks), discards stale queued snapshots during recovery, enforces checked deadlines inside `tokio::select!`, rejects aliased/existing manifest paths (`create_new`), and persists exact nanosecond + millisecond staleness in `SessionManifest`.
  - Covered by 6 offline local-loopback WebSocket integration tests in `crates/bookguard-live/tests/loopback_live.rs` plus an opt-in `#[ignore]` live smoke test.
- **Compact Fixed-Depth Book & Fair Interleaved A/B Benchmarks (`B-0014`):**
  - Pure-safe `CompactOrderBook` in `crates/bookguard-core/src/fast_book.rs` maintains pre-allocated contiguous sorted level slices with input-order snapshot validation, atomic replacement, scale-refresh upserts, zero-quantity deletions, post-batch truncation, and streaming Kraken CRC32 — proven 100% equivalent to `OrderBook` across unit and `proptest` suites.
  - Fair interleaved A/B benchmark engine (`crates/bookguard-core/src/bench_harness.rs` & `benches/hot_path.rs`) populates the full configured depth (`1..=10,000`), runs untimed per-frame differential parity verification applying each parser's own payload to its respective book (exact mantissas, scales, spread, levels, and CRC32), alternates `AB`/`BA` batch rounds after identical warmup, pools balanced paired `AB+BA` per-message latency samples, and reports exact even medians, nearest-rank ceiling quantiles, `Option<f64>` speedups, undersampling flags, and actual post-corpus allocated buffer bytes.
- **CLI Integration, Live Public Verification & `--release` Benchmark Evidence (`B-0015`):**
  - Added `bookguard bench` (100% offline) and `bookguard live` (opt-in read-only public feed) in `crates/bookguard-cli/src/main.rs`, plus `SessionManifest::max_staleness()` inheritance in `bookguard replay --manifest` and integration tests in `crates/bookguard-cli/tests/cli_bench_and_live.rs`.
  - **Opt-in live Kraken WS v2 public verification (`wss://ws.kraken.com/v2`, `BTC/USD`, depth `10`, zero raw capture committed):** `1` snapshot + `24` incremental deltas (`25/25` real Kraken CRC32 checksums verified, `0` parse errors, `0` invalidations, `non_live_leaks=0`, `Final state: Live`).
  - **Reproducible offline `--release` benchmark (`bookguard bench --messages 20000 --warmup 2000 --rounds 5`, `BTC/USD`, depth `10`, `40,000` pooled AB+BA samples/path, `Full-frame parity: VERIFIED`, digest `a8dc9af42119c22f`):**

| Metric | Baseline (`Value` + `BTreeMap`) | Optimized (Streaming `&RawValue` + `CompactOrderBook`) | Speedup |
|---|---:|---:|---:|
| Throughput (batch median) | `98,516 msgs/s` | `104,773 msgs/s` | `1.06x` |
| Batch mean / msg | `10,150.6 ns` | `9,544.4 ns` | `1.06x` |
| Per-msg latency p50* | `10,400 ns` | `10,000 ns` | `1.04x` |
| Per-msg latency p95* | `11,600 ns` | `10,500 ns` | — |
| Per-msg latency p99* | `14,500 ns` | `10,700 ns` | `1.36x` |
| Per-msg latency p99.9* | `22,700 ns` | `17,000 ns` | — |
| Populated contiguous book buffer | `BTreeMap` nodes (struct `88B`) | `1,792B` contiguous (struct `88B`, `Level=64B`) | Eliminates `Value` AST, temp `Vec`s, per-price/qty `String`s, `BTreeMap` nodes |

  *\*Per-message quantiles use nearest-rank ceiling over 40,000 pooled AB+BA samples/path and include `Instant::now()` overhead.*
- **Independent Critical Review (`codex` / `gpt-6.3-astra`, `reasoningEffort=high`):** Initial review and intermediate re-check identified live fail-closed parse recovery, strict `req_id` ack correlation + `select!` ack deadline enforcement, aliased/existing manifest capture-overwrite prevention, escaped-key & status-array parser parity, independent per-parser full-frame parity verification, balanced AB+BA latency passes, full-depth benchmark workload, input-order snapshot error precedence, exact statistics conventions, and nanosecond staleness persistence. All findings were fixed with regression tests and independently confirmed **PASS** on final review.
- **Exit Decision:** Met. Live ingestion continuously verifies real Kraken WS v2 CRC32 checksums with zero non-`Live` leaks, and offline benchmarks fairly quantify Baseline vs. Optimized throughput, tail latency (notably `1.36x` p99 reduction from removing `Value` AST and `BTreeMap` node allocations), and structural footprint. Ready for owner sign-off on `v0.3.0` tag.
