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
