# BookGuard Project Context

This document records the durable scope, architectural boundaries, and engineering goals for **BookGuard**.

## 1. Purpose

- **Goal:** Build a small, deterministic, verifiable Rust engine that maintains a local L2 order book from streaming updates, detects exact state divergence against an exchange-supplied CRC32 oracle, suppresses untrustworthy output, recovers cleanly via snapshot resync, records sessions crash-safely, and replays failures deterministically offline.
- **Why this project exists:** To prove production compiled systems engineering (Rust, streaming state machines, exact fixed-point/decimal arithmetic, crash-safe storage, fault injection, and measured hot-path optimization) without coupling success to proprietary market-data licensing or retail trading alpha.
- **Independent from sibling repos:** BookGuard has zero runtime, code, credential, or data-directory coupling to `volarith`, `ordelith`, or `nse-backtesting`. It adopts proven governance and durability patterns cleanly from scratch in Rust.

## 2. Core Engineering Constraints

- **Zero spend & zero trading exposure:** Public read-only market data only (`wss://ws.kraken.com/v2`), zero broker credentials, zero order submission, zero capital at risk.
- **External ground truth (anti-vibe-code discipline):** Correctness is verified against Kraken's published v2 CRC32 specification, live Kraken WebSocket v2 frames, and an independent offline Python reference verifier—not self-graded toy tests.
- **Pure synchronous core, isolated async edge:** All core logic (exact decimals, L2 book, CRC32 checksum, health state machine, crash-safe journal, replay, fault injector) is deterministic synchronous Rust with `#![forbid(unsafe_code)]`. Async networking lives strictly in an isolated adapter layer.
- **Small enough to own completely:** Target ~1,800–2,500 lines of crisp core Rust so every state transition, data structure choice, and benchmark number can be read, modified, and defended live without guesswork.
- **Reproducible offline first:** Any engineer can clone the repository and run the full test suite, fault-injection demo, and latency benchmarks with **zero internet access** using committed synthetic fixtures. Raw live exchange captures are never committed or redistributed.

## 3. Target Architecture (v0.1 – v0.3)

```text
Kraken WS v2 (async edge) ──┐
                            ├──► Framed Crash-Safe Journal (fsync + frame CRC + torn-tail quarantine)
Synthetic / Recorded Log ───┘                 │
                                              ▼
                               Deterministic Replay / Fault Injector
                                              │
                                              ▼
                         BookGuard Pure Sync Core (#![forbid(unsafe_code)])
                  ┌────────────────────────────────────────────────────────┐
                  │ Exact Decimal & Time Types  →  L2 Book (Top-N)         │
                  │ Kraken v2 CRC32 Oracle      →  Crossed/Stale Guards    │
                  │ Health State Machine:                                  │
                  │   Disconnected → Syncing → Live → Invalidated → Resync │
                  └────────────────────────────────────────────────────────┘
                                              │
                                              ▼
                   Gated Output (suppressed unless Live) + Diagnostic Report
```

## 4. Non-Goals (Explicitly Excluded in v0.x)

- No order execution, OMS, broker API keys, or live trading strategies.
- No profitability, alpha, or statistical backtesting claims.
- No `unsafe` Rust or premature lock-free data structures before baseline benchmarks.
- No GUI or web dashboard—CLI + structured JSON/text reports only.
- No redistribution of live exchange market data inside Git.

## 5. Future Expansion Path (P05, Only If Warranted After v0.3.0)

If BookGuard proves valuable after shipping `v0.3.0`, the venue-agnostic core and protocol-adapter boundary support clean expansion to:
1. **Second live venue** with sequence-number gap semantics (e.g., Coinbase or Binance).
2. **Nasdaq ITCH 5.0 binary L3 order-book replay** (fixed-width binary parsing + order-ID slab allocation).
3. **Arrow/Parquet export or PyO3 bindings** for downstream quantitative research.
