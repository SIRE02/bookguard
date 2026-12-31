# Decision Record `D-0001` · Architecture and External Verification Oracle

- **Decision ID:** `D-0001`
- **Linked Job:** `B-0001 · Establish BookGuard project rules and P01 briefs`
- **Date:** `2026-12-31`
- **Status:** `APPROVED`
- **Authorised Spend & Market Exposure:** `₹0` spend, zero credentials, zero trading exposure

## 1. Decision

Build **BookGuard** as a pure-Rust (`#![forbid(unsafe_code)]`) L2 market-data integrity, checksum verification, crash-safe capture, and deterministic replay engine using **Kraken's public WebSocket v2 L2 book feed** as the live external CRC32 oracle, paired with **committed synthetic fixtures** for 100% offline reproducibility and an **independent Python reference verifier**.

## 2. Rationale

1. **Eliminates proprietary-data and alpha blockers:** Unlike retail Indian options research (which requires costly institutional historical L2 feeds, multi-year prospective recording, and clearing high statutory/spread hurdles), Kraken WS v2 is free, unauthenticated, reachable from this workstation (verified `2026-12-31`: `ws.kraken.com:443` TCP OK, `api.kraken.com/0/public/Time` HTTP 200), and supplies an independent exchange-computed CRC32 checksum on every snapshot and update.
2. **Proves real compiled systems engineering (not a 6th research study):** Exercises exact decimal/fixed-point arithmetic, explicit state-machine safety (`Live` vs. `Invalidated`), torn-tail crash recovery, deterministic replay, fault injection, property testing, and measured baseline-vs-optimized hot-path latency/memory benchmarks.
3. **Pure synchronous core + isolated async edge:** Keeps ~85% of the codebase deterministic, easy to reason about, fast to test offline, and straightforward to extend in `P05` (e.g., sequence-number venues or Nasdaq ITCH 5.0 binary L3 replay) without rewriting the core.

## 3. Alternatives Considered and Rejected for v0.x

- **Generic "full Rust algo trading framework":** Too broad, easy to leave half-finished, low depth per module.
- **Standalone toy matching engine on synthetic orders only:** No external ground-truth oracle; easily dismissed as a textbook exercise.
- **Live trading bot:** Conflates infrastructure quality with unproven strategy alpha and introduces capital risk.
- **Premature `unsafe` / lock-free micro-optimizations:** Adds correctness hazards without measured baseline bottlenecks; deferred until profiled benchmarks justify complexity.

## 4. Owner Sign-Off

- **Approved (`2026-12-31`):** Repository name `bookguard`, phase plan `P00`–`P05`, `B-0001` root commit on `main`, and `stable-x86_64-pc-windows-gnu` local Rust toolchain (with CI verifying both `ubuntu-latest` and `windows-latest`). Proceed to `B-0002`.
