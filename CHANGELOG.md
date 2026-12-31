# Changelog

All notable changes to BookGuard will be documented in this file.

The format follows Keep a Changelog, and releases follow Semantic Versioning once `v0.1.0` is cut.

## [Unreleased]

## [0.2.0] - 2026-12-31

- Deterministic pure-sync 6-mode fault injector (`crates/bookguard-core/src/fault.rs`) covering `dropped-delta`, `reordered-delta`, `corrupted-checksum`, `crossed-book` (with recomputed valid CRC32), `stale-feed`, and `torn-journal` (mid-frame `.bgj` crash truncation + quarantine-before-truncate recovery + manifest & committed-prefix verification), with adaptive staleness cadence, collision-free delta generation, and double-replay `trace_sha256` verification (`B-0009`, `B-0011`).
- Offline locked `proptest` randomized invariant suite (`crates/bookguard-core/tests/proptest_invariants.rs`) verifying `Decimal` round-trip/ordering/hash/arithmetic, `OrderBook` invariants + locked-book spread + duplicate snapshot atomicity, independent textbook Kraken CRC32 parity, `BookEngine` zero-quote-outside-`Live` + high-water monotonicity, arbitrary journal cut-boundary recovery + `ManifestMismatch` tamper rejection, and multi-configuration fault-injector determinism (`B-0010`, `B-0011`).
- Zero-network `bookguard demo` CLI subcommand (`--mode`, `--seed`, `--symbol`, `--json`, `--help`) with duplicate-flag rejection, end-to-end integration tests, and Astra 6.3 critical review sign-off (`B-0011`).

## [0.1.0] - 2026-12-31

- Initial repository bootstrap, workflow policy, architecture decision (`D-0001`), and `P01` foundation briefs (`B-0001`).
- Cargo workspace with pinned Rust `1.101.0` toolchain, `#![forbid(unsafe_code)]`, `bookguard --version` revision/dirty metadata, and cross-platform GitHub Actions CI (`B-0002`).
- Exact scale-preserving non-negative `Decimal`, distinct `ExchangeTimeNs` / `ReceiptTimeNs` newtypes, validated `Symbol`, and deterministic top-N `OrderBook` with atomic snapshot replacement, delta upserts/deletes/truncation, spread, and crossed-book detection (`B-0003`).
- Kraken WS v2 CRC32 oracle (`crc32fast`, zero-allocation stack digit encoding), official worked example (`3310070434`) plus synthetic edge-case fixtures (`fixtures/crc32_vectors.json`), and independent Python stdlib `zlib.crc32` parity verifier (`scripts/verify_crc32.py`) wired into CI (`B-0004`).
- Explicit 5-state health machine (`Disconnected → Syncing → Live → Invalidated → Resyncing`) with CRC32, crossed-book, staleness, symbol-mismatch, and monotonic receipt-time high-water guards enforcing zero emitted quotes outside `Live` (`B-0005`).
- Versioned binary CRC-framed append-only capture journal (`BGJL`) with exclusive OS locking, `fsync` + Unix parent-directory durability, writer poisoning on uncertain I/O failure, successor-aware torn-tail quarantine vs. mid-file corruption detection, and SHA-256 `SessionManifest` verification (`B-0006`).
- Deterministic offline replay engine with length-prefixed structured `trace_sha256` hashing, manifest-bound single-read journal replay, `bookguard replay` / `recover` / `verify-manifest` CLI subcommands, and `fixtures/synthetic_session.jsonl` (`B-0007`).
