# BookGuard

Deterministic Rust market-data integrity, checksummed L2 order-book, and crash-safe replay engine. Independent offline numerical and checksum parity checks use Python.

**P01 · Offline Foundation (Complete — `0.1.0-dev`).** Core workspace, exact scale-preserving `Decimal`, distinct `ExchangeTimeNs` / `ReceiptTimeNs` timestamps, deterministic top-N `OrderBook`, Kraken WS v2 CRC32 oracle, and independent Python `zlib.crc32` parity checks are verified offline (`B-0001`–`B-0004`). Next phase is `P02` (health state machine, crash-safe journal, and deterministic replay for `v0.1.0`). There is no release tag yet.

## Quick Start (100% Offline)

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --offline -- -D warnings
cargo test --workspace --locked --offline
python scripts/verify_crc32.py
cargo run --locked --offline -p bookguard-cli -- --version
```

Start with the [roadmap](PLAN.md), [project context](docs/PROJECT-CONTEXT.md), [P01 foundation record](docs/phases/P01-foundation.md), and [working agreement](AGENTS.md). The [Git and release policy](docs/workflow.md) defines the branch, review, and reproducibility rules.

Read-only public market data only. No broker credentials, order execution, or redistributed exchange captures in Git. Offline tests and demos run on deterministic synthetic fixtures with zero network access.
