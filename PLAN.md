# BookGuard roadmap

**Active phase — `P03` Complete (`B-0009`–`B-0011` verified, `v0.2.0` release-ready); next phase is `P04` (Live Kraken WS v2 adapter & hot-path benchmarks, targeting `v0.3.0`).** Authorised spend is `₹0` with zero trading exposure.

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

## Reserved jobs for P03

| Job | Proposed branch | Depends on | Evidence required |
|---|---|---|---|
| **B-0009 · Implement deterministic 6-mode fault injector** | `b-0009-deterministic-fault-injector` | `B-0008` (`v0.1.0`) | Pure-sync `fault.rs` with 6 seeded deterministic fault modes, exact failure-mode detection, zero non-live quote leaks, clean recovery, double-replay determinism, workspace at `0.2.0-dev` |
| **B-0010 · Add proptest randomized invariant suite** | `b-0010-proptest-invariants` | `B-0009` | Offline locked `proptest` suite covering `Decimal`, `OrderBook`, Kraken CRC32 parity, `BookEngine` safety invariants, journal torn-tail recovery, and fault determinism |
| **B-0011 · Implement zero-network bookguard demo CLI and P03 closure** | `b-0011-offline-demo-cli` | `B-0010` | One-command offline `bookguard demo` CLI (`--mode`, `--seed`, `--symbol`, `--json`), CLI integration tests, Astra 6.3 critical review, and `v0.2.0` release-readiness evidence |
