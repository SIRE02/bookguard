# P03 · Fault Injection, Property Tests & Offline Demo

Can a skeptical engineer clone the repo, run one offline command, watch corrupted feeds get detected, suppressed, recovered, and reproduced locally?

| Job | Proposed branch | Depends on | Evidence required |
|---|---|---|---|
| **B-0009 · Implement deterministic 6-mode fault injector** | `b-0009-deterministic-fault-injector` | `B-0008` (`v0.1.0`) | Pure-sync `crates/bookguard-core/src/fault.rs` with 6 seeded deterministic fault modes (`dropped-delta`, `reordered-delta`, `corrupted-checksum`, `crossed-book`, `stale-feed`, `torn-journal`), double-replay determinism checks, zero non-live quote leaks, workspace bumped to `0.2.0-dev` |
| **B-0010 · Add proptest randomized invariant suite** | `b-0010-proptest-invariants` | `B-0009` | Offline `proptest` dev-dependency suite covering `Decimal` algebra/ordering/hash, `OrderBook` invariants, Kraken CRC32 streaming vs literal parity, `BookEngine` zero-quote-outside-`Live` & monotonicity invariants, journal torn-tail recovery invariants, and fault-injector determinism |
| **B-0011 · Implement zero-network bookguard demo CLI and P03 closure** | `b-0011-offline-demo-cli` | `B-0010` | One-command offline `bookguard demo` CLI (`--mode`, `--seed`, `--symbol`, `--json`) reporting first divergence, exact cause, suppression, recovery, and bit-identical `trace_sha256`; CLI integration tests; narrow Astra 6.3 critical review; `v0.2.0` release-readiness docs |

## Scope and acceptance checks

### `B-0009` · Deterministic 6-mode fault injector
- **Owned files:** `docs/phases/P03-faults-proptest-demo.md`, `PLAN.md`, `Cargo.toml`, `Cargo.lock`, `crates/bookguard-core/src/fault.rs`, `crates/bookguard-core/src/lib.rs`.
- **Required behaviour:**
  - Bump workspace version to `0.2.0-dev` so untagged post-`v0.1.0` builds never masquerade as `v0.1.0`.
  - Pure synchronous, `#![forbid(unsafe_code)]`, zero-network deterministic synthetic session generator and 6-mode fault injector seeded by `u64`:
    1. `DroppedDelta` — omits a targeted delta frame whose level is disjoint from the next delta, guaranteeing immediate CRC32 divergence on the successor delta.
    2. `ReorderedDelta` — swaps two adjacent deltas while preserving monotonic local receipt slots, guaranteeing CRC32 divergence from out-of-order book state rather than clock regression.
    3. `CorruptedChecksum` — corrupts a delta's wire quantity while retaining the original checksum (with bit-flip fallback on a 1-in-2^32 collision), guaranteeing immediate CRC32 mismatch detection.
    4. `CrossedBook` — injects a bid `>=` best ask and recomputes a *valid* Kraken WS v2 CRC32 so the `CrossedBook` guard is exercised independently of CRC32.
    5. `StaleFeed` — injects a deterministic `Tick` exceeding `max_staleness`, triggering `StaleFeed` invalidation and post-invalidation quote suppression before resync.
    6. `TornJournal` — persists a valid session to a binary `.bgj` journal, deterministically truncates the final frame mid-write, verifies strict-read rejection, runs quarantine-before-truncate `recover_journal`, verifies the quarantine sidecar and `SessionManifest`, and replays the recovered journal twice.
  - Every scenario verifies detection of the *exact intended failure mechanism*, `non_live_quotes_emitted == 0`, clean recovery back to `Live`, and bit-identical double-replay `trace_sha256`.

### `B-0010` · Randomized `proptest` invariant suite
- **Owned files:** `Cargo.toml`, `Cargo.lock`, `crates/bookguard-core/Cargo.toml`, `crates/bookguard-core/tests/proptest_invariants.rs`.
- **Required behaviour:**
  - `proptest` added strictly under `[dev-dependencies]` (zero impact on production binary or library dependency surface) and locked in `Cargo.lock` so `cargo test --workspace --locked --offline` runs with zero network access.
  - Randomized properties verifying `Decimal` round-trip/ordering/hash/arithmetic, `OrderBook` ordering/depth/atomicity/spread/crossed invariants, Kraken CRC32 fast-encoding vs literal textbook reference parity, `BookEngine` zero-quote-outside-`Live` & monotonicity/clearing invariants across arbitrary event streams, `journal.rs` round-trip + arbitrary tail cut-point quarantine recovery, and `fault.rs` seed determinism across all 6 modes.

### `B-0011` · Zero-network `bookguard demo` CLI and P03 closure
- **Owned files:** `crates/bookguard-cli/src/main.rs`, `crates/bookguard-cli/tests/cli_demo.rs`, `README.md`, `PLAN.md`, `CHANGELOG.md`, `docs/phases/P03-faults-proptest-demo.md`.
- **Required behaviour:**
  - `bookguard demo` runs all 6 deterministic fault scenarios offline with zero required arguments, supporting `--mode <MODE>`, `--seed <U64>`, `--symbol <SYM>`, and `--json`.
  - Prints concise per-scenario first divergence, exact cause, quote suppression (`non_live_leaks=0`), recovery status, and double-replay `trace_sha256` verification.
  - Narrow read-only `codex` / `gpt-6.3-astra` (`reasoningEffort=high`) review of `fault.rs`, `proptest_invariants.rs`, and the CLI `demo` path before closing `P03`.

## P03 Outcome (`B-0009`–`B-0011` — Verified, `v0.2.0` Release-Ready)

- **Deterministic 6-Mode Fault Injector (`B-0009`):** Pure synchronous, `#![forbid(unsafe_code)]`, zero-network fault injector in `crates/bookguard-core/src/fault.rs` with SplitMix64 seeded sessions and adaptive staleness cadence covering `dropped-delta`, `reordered-delta`, `corrupted-checksum`, `crossed-book` (recomputed valid CRC32), `stale-feed`, and `torn-journal` (exclusive temp workspace, mid-header and mid-payload crash cuts, quarantine-before-truncate recovery, committed-prefix byte + SHA-256 + direct-replay verification). Workspace bumped to `0.2.0-dev`.
- **Randomized `proptest` Invariant Suite (`B-0010`):** Locked offline `proptest` dev-dependency suite (`crates/bookguard-core/tests/proptest_invariants.rs`) verifying `Decimal` round-trip/ordering/hash/arithmetic, `OrderBook` ordering/depth/zero-deletion/locked-book spread/duplicate snapshot atomicity, independent textbook Kraken CRC32 parity, `BookEngine` zero-quote-outside-`Live` + high-water monotonicity + deterministic replay, arbitrary journal tail cut-boundary recovery + `ManifestMismatch` tamper rejection, and multi-configuration (`Some(1)`..`None`, `0ms`/`300ms`/`5s`) fault determinism.
- **Zero-Network `bookguard demo` CLI (`B-0011`):** One-command `bookguard demo` (`--mode`, `--seed`, `--symbol`, `--json`, `--help`) prints per-scenario divergence, exact cause, quote suppression (`non_live_leaks=0`), recovery status, and double-replay `trace_sha256` proof, with full CLI integration coverage in `crates/bookguard-cli/tests/cli_demo.rs`.
- **Independent Critical Review (`codex` / `gpt-6.3-astra`, `reasoningEffort=high`):** Initial audit surfaced 2 High + 5 Medium + 2 Low edge-case findings (small-depth level bounding + collision regeneration preserving original wire checksums, adaptive staleness cadence + checked timestamps + `Duration::MAX` rejection, locked-book spread guard, snapshot price deduplication + atomicity, exclusive `create_dir` temp guards, stricter sequence/committed-prefix assertions, large-depth cap, CLI `--help`/duplicate flag rejection, stronger property references). All 9 findings were fixed and independently verified **PASS WITH MINOR NOTES** on re-check, and the 2 minor test-sensitivity notes were tightened immediately after.
- **Exit Decision:** Met. A single offline command (`cargo run --locked --offline -p bookguard-cli -- demo`) detects all 6 failure modes, suppresses all non-`Live` quotes (`non_live_leaks=0`), recovers cleanly, and proves bit-identical double-replay locally with zero network access. Ready for owner sign-off on `v0.2.0` tag and/or `P04`.
