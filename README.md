# BookGuard

Deterministic Rust market-data integrity, checksummed L2 order-book, and crash-safe replay engine. Independent offline numerical and checksum parity checks use Python.

**P02 · State Machine, Crash-Safe Capture & Replay (Complete — `0.1.0-dev`, `v0.1.0` release candidate ready).** Pure-Rust L2 book core, Kraken WS v2 CRC32 oracle + Python parity (`P01`), explicit 5-state health machine (`Disconnected → Syncing → Live → Invalidated → Resyncing`) with zero-quote-on-invalidated safety, CRC-framed `fsync` capture journal with exclusive locking and torn-tail quarantine, SHA-256 manifests, and deterministic offline replay CLI (`P02`) are verified offline (`B-0001`–`B-0007`). Release tag `v0.1.0` awaits owner sign-off.

## Quick Start (100% Offline)

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --offline -- -D warnings
cargo test --workspace --locked --offline
python scripts/verify_crc32.py
cargo run --locked --offline -p bookguard-cli -- --version
cargo run --locked --offline -p bookguard-cli -- replay fixtures/synthetic_session.jsonl
```

Start with the [roadmap](PLAN.md), [project context](docs/PROJECT-CONTEXT.md), [P01 foundation record](docs/phases/P01-foundation.md), [P02 state/journal/replay record](docs/phases/P02-state-journal-replay.md), and [working agreement](AGENTS.md). The [Git and release policy](docs/workflow.md) defines the branch, review, and reproducibility rules.

Read-only public market data only. No broker credentials, order execution, or redistributed exchange captures in Git. Offline tests and demos run on deterministic synthetic fixtures with zero network access.
