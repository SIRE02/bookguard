# P02 · State Machine, Crash-Safe Capture & Replay

Can we replay a captured or synthetic session twice with bit-identical state transitions, recover cleanly from mid-write truncation, and guarantee zero emitted quotes while `Invalidated`?

| Job | Proposed branch | Depends on | Evidence required |
|---|---|---|---|
| **B-0005 · Implement health state machine and book guards** | `b-0005-health-state-machine` | `B-0004` | Explicit 5-state machine (`Disconnected → Syncing → Live → Invalidated → Resyncing`), CRC32/crossed-book/staleness/symbol/monotonicity guards, deterministic transition log & counters, unit tests proving zero quotes emitted while non-`Live` |
| **B-0006 · Implement CRC-framed fsync journal, torn-tail quarantine, and SHA-256 manifest** | `b-0006-crash-safe-journal` | `B-0005` | Versioned binary CRC32-framed append-only journal (`fsync`), strict vs recovery scan distinguishing mid-file corruption from torn tail, quarantine-then-truncate crash recovery, SHA-256 manifest generation & tamper verification |
| **B-0007 · Implement deterministic offline replay engine, CLI, and P02 review/closure** | `b-0007-deterministic-replay` | `B-0006` | Pure-sync replay engine with canonical `trace_sha256`, CLI `replay` / `recover` / `verify-manifest` commands, synthetic fixture session, double-replay bit-identical proof, Astra 6.3 critical review of `state.rs` + `journal.rs` + `replay.rs`, and `v0.1.0` release-readiness evidence |

## Scope and acceptance checks

### `B-0005` · Health state machine and book guards
- **Owned files:** `docs/phases/P02-state-journal-replay.md`, `PLAN.md`, `crates/bookguard-core/src/state.rs`, `crates/bookguard-core/src/lib.rs`.
- **Required behaviour:**
  - Pure synchronous, deterministic state machine (`BookEngine`) with zero wall-clock reads inside the core (`Tick { now: ReceiptTimeNs }` supplies deterministic time).
  - Explicit states: `Disconnected`, `Syncing`, `Live`, `Invalidated(InvalidationReason)`, `Resyncing`.
  - Guards: CRC32 mismatch, crossed/locked book (`best_bid >= best_ask`), feed staleness (`elapsed > max_staleness` on both `Tick` and `Delta`), symbol mismatch, invalid snapshot levels, and non-monotonic receipt timestamps.
  - Hard safety invariant: zero quotes emitted (`emitted_quote == None` and `current_quote() == None`) in every state other than `Live`; recovering from `Invalidated` requires explicit `RequestResync` (`Resyncing`) followed by a valid `Snapshot`.

### `B-0006` · CRC-framed fsync journal, torn-tail quarantine, and SHA-256 manifest
- **Owned files:** `Cargo.toml`, `Cargo.lock`, `crates/bookguard-core/Cargo.toml`, `crates/bookguard-core/src/journal.rs`, `crates/bookguard-core/src/lib.rs`.
- **Required behaviour:**
  - Versioned binary journal (`BGJL` magic + version) storing monotonic `seq`, bounded `payload_len`, header+payload IEEE CRC32, and UTF-8 canonical JSON payload with exact string decimals.
  - `fsync` (`sync_all`) on header creation, frame append (default `SyncMode::AlwaysFsync`), quarantine sidecar write, and journal truncation.
  - Crash recovery (`quarantine_torn_tail`): detects truncated header, truncated payload, or corrupt tail frame at EOF; writes exact trailing bytes to a quarantine file and `fsync`s it before truncating the journal to the last verified frame offset; fails loudly on mid-file corruption (never silently drops subsequent frames).
  - `SessionManifest`: records SHA-256 digest, byte length, frame count, and sequence range; `verify_journal` fails on any single-byte tampering or truncation.

### `B-0007` · Deterministic offline replay engine, CLI, and P02 closure
- **Owned files:** `crates/bookguard-core/src/replay.rs`, `crates/bookguard-core/src/lib.rs`, `crates/bookguard-cli/`, `fixtures/synthetic_session.jsonl`, and P02 closure docs (`PLAN.md`, `README.md`, `CHANGELOG.md`, `docs/phases/P02-state-journal-replay.md`).
- **Required behaviour:**
  - Deterministic `replay_events` and `replay_journal` producing `ReplayReport` with a canonical `trace_sha256` digest across all steps, state transitions, and emitted quotes.
  - CLI commands: `bookguard replay`, `bookguard recover`, `bookguard verify-manifest` (preserving `--version` / `--help`).
  - Integration tests verifying double-replay bit-identical output, mid-write truncation recovery via CLI, manifest tamper rejection, and zero quotes emitted while `Invalidated`.
- **Critical review trigger:** Mandatory narrow read-only `codex` / `gpt-6.3-astra` (`reasoningEffort=high`) audit of `state.rs` (zero output while `Invalidated`) and `journal.rs` (torn-tail crash recovery vs mid-file corruption) + `replay.rs` before closing `P02`.

## P02 Outcome (`B-0005`–`B-0007` — Verified, `v0.1.0` Release-Ready)

- **Health State Machine & Guards (`B-0005`):** Explicit 5-state machine (`Disconnected → Syncing → Live → Invalidated → Resyncing`) in `crates/bookguard-core/src/state.rs` guarantees zero quotes emitted in every non-`Live` state (`StepOutcome.emitted_quote` and `BookEngine::current_quote()`), clears book state on invalidation/disconnect, and enforces CRC32, crossed-book, staleness, symbol-mismatch, and monotonic receipt-time high-water guards (including backwards `Tick` rejection and stale snapshot rejection across repeated `RequestResync` events).
- **Crash-Safe Journal & SHA-256 Manifest (`B-0006`):** Versioned binary `BGJL` v1 journal in `crates/bookguard-core/src/journal.rs` with header+payload IEEE CRC32, exclusive OS locking (`File::try_lock`), `fsync` + Unix parent-directory sync, writer poisoning on uncertain I/O failures, successor-frame scanning (`cand_seq > expected_seq`) to refuse destructive recovery on mid-file length corruption, single-handle quarantine-before-truncate recovery, and single-read SHA-256 `SessionManifest::verify_and_read_journal`.
- **Deterministic Offline Replay & CLI (`B-0007`):** `crates/bookguard-core/src/replay.rs` produces bit-identical `ReplayReport`s and length-prefixed structured `trace_sha256` digests (`BGTR\x01`), rejects conflicting manifest overrides, and exposes `bookguard replay`, `bookguard recover`, and `bookguard verify-manifest` exercised end-to-end against `fixtures/synthetic_session.jsonl` and binary `.bgj` journals.
- **Independent Critical Review (`codex` / `gpt-6.3-astra`, `reasoningEffort=high`):** Initial audit identified 4 High + 4 Medium findings (mid-file inflated length successor check, parent-dir sync, exclusive locking + single-handle recovery, receipt-time high-water mark, writer poisoning, manifest-bound single-read replay, structured trace hashing, and exact CLI assertions); all findings were fixed with regression tests and verified **PASS** on independent re-check.
- **Exit Decision:** Met. Double-replay produces byte-for-byte identical output and `trace_sha256`, mid-write truncation quarantines trailing bytes and recovers cleanly without touching mid-file corruption, and `non_live_quotes_emitted == 0` is enforced everywhere. Ready for owner sign-off on `v0.1.0` tag and/or `P03`.
