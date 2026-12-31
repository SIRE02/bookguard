# Changelog

All notable changes to BookGuard will be documented in this file.

The format follows Keep a Changelog, and releases follow Semantic Versioning once `v0.1.0` is cut.

## [Unreleased]

- Initial repository bootstrap, workflow policy, architecture decision (`D-0001`), and `P01` foundation briefs (`B-0001`).
- Cargo workspace (`0.1.0-dev`) with pinned Rust `1.101.0` toolchain, `#![forbid(unsafe_code)]`, `bookguard --version` revision/dirty metadata, and cross-platform GitHub Actions CI (`B-0002`).
- Exact scale-preserving non-negative `Decimal`, distinct `ExchangeTimeNs` / `ReceiptTimeNs` newtypes, validated `Symbol`, and deterministic top-N `OrderBook` with atomic snapshot replacement, delta upserts/deletes/truncation, spread, and crossed-book detection (`B-0003`).
- Kraken WS v2 CRC32 oracle (`crc32fast`, zero-allocation stack digit encoding), official worked example (`3310070434`) plus synthetic edge-case fixtures (`fixtures/crc32_vectors.json`), and independent Python stdlib `zlib.crc32` parity verifier (`scripts/verify_crc32.py`) wired into CI (`B-0004`).
