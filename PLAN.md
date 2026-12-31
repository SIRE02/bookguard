# BookGuard roadmap

**Active phase — P01 (Offline foundation & exact book core).** `B-0001` (P00 bootstrap, governance, `D-0001`, and `P01` briefs) is approved and committed on `main`. Ready to begin `B-0002` (`b-0002-establish-rust-workspace`). Authorised spend is `₹0` with zero trading exposure.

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
| [docs/phases/P01-foundation.md](docs/phases/P01-foundation.md) | P01 Rust workspace, exact decimal/book types, and Kraken CRC32 oracle briefs (`B-0002`–`B-0004`) |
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

## Reserved jobs for P01

| Job | Proposed branch | Depends on | Evidence required |
|---|---|---|---|
| **B-0002 · Establish Rust workspace and offline checks** | `b-0002-establish-rust-workspace` | `B-0001` | Local Rust toolchain verified, Cargo workspace at `0.1.0-dev`, `#![forbid(unsafe_code)]`, `rustfmt`/`clippy`/test checks, GitHub Actions CI workflow (Linux + Windows), and automated commit/version hygiene checks |
| **B-0003 · Implement exact decimal, time and L2 book types** | `b-0003-define-book-types` | `B-0002` | Exact decimal representation preserving Kraken digit precision (no `f64` book state), `ExchangeTimeNs` vs. `ReceiptTimeNs` newtypes, top-N L2 book with snapshot/delta/delete semantics, crossed-book detection, and unit tests |
| **B-0004 · Implement Kraken v2 CRC32 oracle and Python parity** | `b-0004-kraken-crc32-oracle` | `B-0003` | Exact Kraken WS v2 CRC32 checksum formatter & validator passing Kraken's official worked example, edge-case suite (trailing zeros, <10 levels, >10 levels truncation, deletes), independent Python reference verifier, and Astra critical review if any edge ambiguity arises |
