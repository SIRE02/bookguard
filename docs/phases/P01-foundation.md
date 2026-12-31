# P01 · Offline Foundation & Exact Book Core

Can a clean checkout compile with `#![forbid(unsafe_code)]`, reject invalid inputs, maintain an exact top-N L2 order book with zero floating-point rounding drift, and match Kraken's published WS v2 CRC32 specification plus an independent Python reference verifier?

| Job | Proposed branch | Depends on | Evidence required |
|---|---|---|---|
| **B-0002 · Establish Rust workspace and offline CI checks** | `b-0002-establish-rust-workspace` | `B-0001` | Local Rust toolchain installed & verified (`rustc`, `cargo`, `rustfmt`, `clippy`), Cargo workspace at `0.1.0-dev`, `#![forbid(unsafe_code)]`, CLI `--version` with source revision metadata, offline `cargo test`, and GitHub Actions CI (`ubuntu-latest` + `windows-latest`) |
| **B-0003 · Implement exact decimal, time and L2 book types** | `b-0003-define-book-types` | `B-0002` | Exact decimal representation preserving Kraken tick/lot precision (no `f64` book state), distinct `ExchangeTimeNs` / `ReceiptTimeNs` newtypes, L2 book supporting snapshot, upsert, zero-qty delete, depth truncation, best-bid/ask, spread, and crossed-book detection, with unit tests |
| **B-0004 · Implement Kraken v2 CRC32 oracle and Python parity** | `b-0004-kraken-crc32-oracle` | `B-0003` | Exact Kraken WS v2 CRC32 formatter and validator matching Kraken's official published worked example, edge cases (trailing zeros, leading zeros, fractional-only prices `< 1.0`, fewer than 10 levels, >10 levels), plus independent offline Python parity verifier (`scripts/verify_crc32.py`) tested in CI |

## Scope and acceptance checks

### `B-0002` · Rust workspace and offline CI checks
- **Owned files:** `Cargo.toml`, `Cargo.lock`, `rust-toolchain.toml`, `crates/bookguard-core/`, `crates/bookguard-cli/`, `.github/workflows/ci.yml`.
- **Required behaviour:** Single workspace version (`0.1.0-dev`) inherited by crates; `#![forbid(unsafe_code)]` at crate roots; `bookguard --version` prints version + git SHA/dirty flag; `cargo fmt --all -- --check`, `cargo clippy --workspace --all-targets -- -D warnings`, and `cargo test --workspace` all pass cleanly offline.
- **Explicit exclusions:** No live networking crates (`tokio-tungstenite`) yet; keep `P01` strictly lean and offline.

### `B-0003` · Exact decimal, time, and L2 book types
- **Owned files:** `crates/bookguard-core/src/{decimal.rs,time.rs,book.rs,error.rs,lib.rs}` and unit tests.
- **Required behaviour:**
  - Reject NaN, Inf, negative prices/quantities, malformed decimal strings, and invalid/empty symbols.
  - Preserve exact scale/string formatting needed by Kraken's CRC32 algorithm (e.g., `"95000.10"` preserves its trailing zero when formatted for checksum calculation).
  - Separate `ExchangeTimeNs` from `ReceiptTimeNs` via distinct Rust newtypes so timestamps cannot be accidentally swapped.
  - Deterministic L2 book: bids ordered descending, asks ordered ascending; `qty == 0` removes the level; `apply_snapshot` replaces state cleanly; `apply_delta` updates incrementally and truncates depth when configured; `is_crossed()` detects `best_bid >= best_ask`.

### `B-0004` · Kraken v2 CRC32 oracle and independent Python parity
- **Owned files:** `crates/bookguard-core/src/checksum.rs`, `fixtures/crc32_vectors.json`, `scripts/verify_crc32.py`, and integration tests.
- **Required behaviour:**
  - Implement Kraken's exact v2 checksum rule: top 10 asks ascending then top 10 bids descending; for each level strip `.` and strip leading `0`s from price and qty strings, concatenate `price_digits + qty_digits`, compute IEEE CRC32 (`crc32fast`).
  - Pass Kraken's official documentation example verbatim AND a comprehensive edge-case fixture file (`fixtures/crc32_vectors.json`) covering trailing zeros, values `< 1.0` (`0.00450` → `"450"`), zero-removal transitions, `< 10` levels, and `> 10` levels (ensuring level 11+ is excluded).
  - Run `scripts/verify_crc32.py` (pure standard-library Python `zlib.crc32`) against the same fixture file and verify 100% agreement with Rust output.
- **Critical review trigger:** Escalate `B-0004` (`decimal.rs` + `checksum.rs` + `fixtures/crc32_vectors.json`) to a narrow read-only Astra 6.3 review if any formatting ambiguity or rounding edge case appears.

## P01 Outcome (`B-0002`–`B-0004` — Verified)

- **Toolchain & Workspace (`B-0002`):** Pinned `1.101.0` via `rust-toolchain.toml` (`x86_64-pc-windows-gnu` locally, `ubuntu-latest` + `windows-latest` in `.github/workflows/ci.yml`), `#![forbid(unsafe_code)]` enforced at workspace lints and crate roots, CLI `--version` exposes workspace version + git revision/dirty status.
- **Exact Book Core (`B-0003`):** Pure-Rust `Decimal` (`u128` mantissa + `u8` scale `<= 18`) preserves exact trailing-zero formatting while enforcing overflow-free numerical `Eq`/`Ord` and normalized `Hash`; distinct `ExchangeTimeNs` / `ReceiptTimeNs` newtypes prevent timestamp swaps at compile time (`compile_fail` doctest); deterministic `OrderBook` supports atomic snapshots, delta upserts/deletes/truncation, and locked/inverted crossed-book detection.
- **Kraken WS v2 CRC32 Oracle & Parity (`B-0004`):** Zero-allocation streaming CRC32 (`crc32fast`) passes Kraken's official WS v2 worked example (`3310070434`) verbatim plus 8 synthetic edge-case vectors (11 checkpoints total) in `fixtures/crc32_vectors.json`, verified identically by Rust integration tests and independent Python stdlib `scripts/verify_crc32.py`.
- **Independent Critical Review:** Read-only `codex` / `gpt-6.3-astra` (`reasoningEffort=high`) audit returned **PASS WITH MINOR NOTES** (no material correctness defects; independently recomputed all 9 vectors / 11 checkpoints including `3310070434`; both minor notes—`spread()` overflow doc/regression test and strict canonical decimal admissibility checks in `verify_crc32.py`—were addressed before closing `P01`).
- **Exit Decision:** Met. Clean checkout compiles with `#![forbid(unsafe_code)]`, rejects invalid inputs, and matches Kraken's official CRC32 vector plus independent Python parity offline. Ready to open `P02` upon owner approval.
