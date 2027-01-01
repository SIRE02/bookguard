# BookGuard

Deterministic Rust market-data integrity, checksummed L2 order-book, and crash-safe replay engine. Independent offline numerical and checksum parity checks use Python.

**Released `v0.3.0` (`P00`–`P04` Complete).** Pure-Rust L2 book core, Kraken WS v2 CRC32 oracle + Python parity (`P01`), explicit 5-state health machine (`Disconnected → Syncing → Live → Invalidated → Resyncing`) with zero-quote-on-invalidated safety, CRC-framed `fsync` capture journal with exclusive locking and torn-tail quarantine, SHA-256 manifests, deterministic offline replay (`P02`), deterministic 6-mode fault injector, randomized `proptest` invariants, one-command offline `bookguard demo` (`P03`), isolated async Kraken WS v2 public adapter with `req_id`-correlated auto-resync (`bookguard live`), `CompactOrderBook`, and reproducible interleaved A/B hot-path benchmarks (`bookguard bench`) (`P04`) are verified (`B-0001`–`B-0016`). `P05` is deferred pending owner decision.

## Quick Start (100% Offline)

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --offline -- -D warnings
cargo test --workspace --locked --offline
python scripts/verify_crc32.py
cargo run --locked --offline -p bookguard-cli -- --version
cargo run --locked --offline -p bookguard-cli -- demo
cargo run --locked --offline -p bookguard-cli -- replay fixtures/synthetic_session.jsonl
cargo run --release --locked --offline -p bookguard-cli -- bench --messages 20000 --rounds 5
```

Opt-in read-only public Kraken WS v2 live check (unauthenticated, zero credentials):

```bash
cargo run --locked --offline -p bookguard-cli -- live --symbol BTC/USD --depth 10 --max-messages 25
```

Start with the [roadmap](PLAN.md), [project context](docs/PROJECT-CONTEXT.md), [P01 foundation record](docs/phases/P01-foundation.md), [P02 state/journal/replay record](docs/phases/P02-state-journal-replay.md), [P03 faults/proptest/demo record](docs/phases/P03-faults-proptest-demo.md), [P04 live/benchmarks record](docs/phases/P04-live-adapter-benchmarks.md), and [working agreement](AGENTS.md). The [Git and release policy](docs/workflow.md) defines the branch, review, and reproducibility rules.

Read-only public market data only. No broker credentials, order execution, or redistributed exchange captures in Git. Offline tests and demos run on deterministic synthetic fixtures with zero network access.

## License

Licensed under the [MIT License](LICENSE).
