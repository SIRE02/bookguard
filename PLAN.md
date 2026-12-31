# BookGuard roadmap

**Active phase — `P04` Complete (`B-0013`–`B-0015` verified, `v0.3.0` release-ready; `v0.2.0` shipped on `main` at `eba2fbac2380`); `P05` remains deferred pending explicit owner approval.** Authorised spend is `₹0` with zero trading exposure.

## How to read the project

Use three levels. A **phase** answers an engineering question. A **job** produces one reviewable change. A **release** identifies a tested snapshot someone can clone and run reproducibly.

Keep one coordinator thread and store durable project state in the repository so any session can resume from a clean checkout.

| Record | Purpose |
|---|---|
| [README.md](README.md) | Current capabilities, limitations, and quick start from a clean checkout |
| [PLAN.md](PLAN.md) | Active phase, roadmap, exit decisions, deferred scope, and reserved jobs |
| [AGENTS.md](AGENTS.md) | Roles, model routing, safety boundaries, and stop conditions |
| [docs/PROJECT-CONTEXT.md](docs/PROJECT-CONTEXT.md) | Durable scope, non-goals, architecture boundary, and resume/learning goals |
| [docs/workflow.md](docs/workflow.md) | Naming rules, job brief template, Git/PR flow, and release/tag policy |
| [docs/phases/P00-bootstrap.md](docs/phases/P00-bootstrap.md) | P00 bootstrap record and live pre-flight verification evidence (`B-0001`) |
| [docs/phases/P01-foundation.md](docs/phases/P01-foundation.md) | P01 Rust workspace, exact decimal/book types, and Kraken CRC32 oracle briefs & exit evidence (`B-0002`–`B-0004`) |
| [docs/phases/P02-state-journal-replay.md](docs/phases/P02-state-journal-replay.md) | P02 health state machine, crash-safe journal, torn-tail recovery, and deterministic replay briefs & exit evidence (`B-0005`–`B-0007`) |
| [docs/phases/P03-faults-proptest-demo.md](docs/phases/P03-faults-proptest-demo.md) | P03 deterministic 6-mode fault injector, proptest invariants, and zero-network `bookguard demo` briefs & exit evidence (`B-0009`–`B-0011`) |
| [docs/phases/P04-live-adapter-benchmarks.md](docs/phases/P04-live-adapter-benchmarks.md) | P04 isolated async Kraken WS v2 adapter, compact book, and A/B hot-path benchmark briefs & exit evidence (`B-0013`–`B-0015`) |
| [docs/decisions/D-0001-architecture-and-oracle.md](docs/decisions/D-0001-architecture-and-oracle.md) | Architecture, external CRC32 oracle, and pure-sync core decision record |
| [CHANGELOG.md](CHANGELOG.md) | User-visible changes, verified benchmark updates, and compatibility notes by version |

Create documents only when they carry concrete decisions or specifications. Keep job briefs in their phase file. Pull requests (or job commit summaries before a remote is attached) hold review discussion and verification output.

## Proposed phases and exit decisions

| Phase | Deliverables | Exit decision | Release candidate |
|---|---|---|---|
| **P00 · Bootstrap** | Operating rules, workflow, architecture boundary (`D-0001`), live pre-flight check, and `P01` job briefs (`B-0001`) | Are the scope, free external oracle, toolchain plan, and `P01` acceptance checks clear with `₹0` spend? | None |
| **P01 · Offline foundation & exact book core** | Rust workspace (`0.1.0-dev`), pinned toolchain & CI checks, exact decimal/time/L2 book types, Kraken v2 CRC32 oracle, independent Python parity verifier | Does a clean checkout compile with `#![forbid(unsafe_code)]`, reject invalid inputs, and match Kraken's official CRC32 vector and independent Python parity on all edge cases? | None |
| **P02 · State machine, crash-safe capture & replay** | Explicit health state machine (`Disconnected → Syncing → Live → Invalidated → Resyncing`), crossed-book and staleness guards, CRC-framed append-only capture log with `fsync` and torn-tail quarantine, SHA-256 manifest, deterministic offline replay CLI | Can we replay a captured or synthetic session twice with bit-identical state transitions, recover cleanly from mid-write truncation, and guarantee zero emitted quotes while `Invalidated`? | `v0.1.0` |
| **P03 · Fault injection, property tests & offline demo** | Deterministic fault injector (6 failure modes), `proptest` randomized invariants, and zero-network `bookguard demo` CLI report showing first divergence, cause, recovery, and stats | Can a skeptical engineer clone the repo, run one offline command, watch corrupted feeds get detected, suppressed, recovered, and reproduced locally? | `v0.2.0` |
| **P04 · Live Kraken WS v2 adapter & hot-path benchmarks** | Isolated async `tokio-tungstenite` Kraken WS v2 adapter (`BTC/USD`, depth 10) with automatic resync, plus reproducible Baseline (`BTreeMap` + `serde_json::Value`) vs. Optimized (compact fixed-depth book + typed parser) latency and allocation benchmarks | Does live ingestion continuously verify real Kraken CRC32 checksums, and do offline benchmarks cleanly quantify baseline vs. optimized throughput, p50/p99/p99.9 latency, and memory? | `v0.3.0` |
| **P05 · Global protocol expansion** *(Deferred)* | Second venue with sequence-number gap semantics (Coinbase/Binance), Nasdaq ITCH 5.0 binary L3 replay, Arrow/Parquet export, or PyO3 bindings | Proceed only after `v0.3.0` ships cleanly and owner explicitly approves a `P05` target | Separate release decision |

**Explicitly deferred / out of scope** — Order execution, broker APIs, trading strategies, profit/alpha claims, GUI dashboards, ML/LLM signals, `unsafe` Rust, and lock-free micro-optimizations without prior benchmark evidence.

## Reserved jobs for P04

| Job | Proposed branch | Depends on | Evidence required |
|---|---|---|---|
| **B-0013 · Implement Kraken WS v2 wire parser and isolated live adapter crate** | `b-0013-kraken-live-adapter` | `B-0012` (`v0.2.0`) | Pure-sync Kraken WS v2 `Value` + `&RawValue` parsers, isolated async `crates/bookguard-live` (`#![forbid(unsafe_code)]`, automatic resync, optional `.bgj` capture), offline loopback WS tests + opt-in `#[ignore]` live smoke test, workspace at `0.3.0-dev` |
| **B-0014 · Implement compact fixed-depth book and reproducible A/B hot-path benchmarks** | `b-0014-compact-book-benchmarks` | `B-0013` | `CompactOrderBook` proven equivalent to `OrderBook` via unit + `proptest`, interleaved `ABBA` A/B benchmark harness quantifying Baseline vs. Optimized throughput, p50/p95/p99/p99.9 latency, and structural footprint |
| **B-0015 · Wire bookguard live & bench CLI, run live check & Astra 6.3 review, close P04** | `b-0015-live-bench-cli-closure` | `B-0014` | `bookguard live` & `bookguard bench` CLI + integration tests, opt-in live Kraken CRC32 verification summary, `--release` benchmark report, Astra 6.3 methodology & safety review, and `v0.3.0` readiness |
