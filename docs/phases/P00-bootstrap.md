# P00 · Bootstrap

Establish the BookGuard repository structure, operating rules, workflow, architecture decision, and `P01` build briefs with `₹0` spend and verified public endpoint reachability.

| Job | Proposed branch | Depends on | Evidence required |
|---|---|---|---|
| **B-0001 · Establish BookGuard project rules and P01 briefs** | Initial owner-approved root commit on `main` | Owner approves bootstrap | Repository initialized, ignore/line-ending rules, `README.md`, `PLAN.md`, `AGENTS.md`, `docs/workflow.md`, `docs/PROJECT-CONTEXT.md`, `D-0001`, `P00`/`P01` phase files, `CHANGELOG.md`, and live pre-flight verification evidence. No tag |

## Live Pre-Flight Verification (`2026-12-31`)

Before committing to `P01`, local environment and public oracle reachability were checked directly from this workstation:

1. **Public oracle reachability (verified live, unauthenticated, `₹0`):**
   - `ws.kraken.com:443` — `TcpSucceeded=True` (`104.16.15.28`)
   - `https://api.kraken.com/0/public/Time` — **HTTP 200** (`{"error":[],"result":{"unixtime":1798713294,...}}`)
2. **Local toolchain status (input to `B-0002`):**
   - `rustc` / `cargo`: not yet installed.
   - `winget`: available.
   - `vswhere.exe` / MSVC Build Tools: not installed (`x86_64-pc-windows-gnu` via `rustup` gives a fast, lightweight local install; MSVC Build Tools is optional).
3. **Authorised spend & exposure:** `₹0`, read-only public endpoint, zero credentials, zero orders.

## P00 Outcome (`B-0001` — Approved & Complete)

- **Status:** Owner approved `B-0001` (`bookguard` repo name, `P00`–`P05` phase roadmap, and `x86_64-pc-windows-gnu` local Rust toolchain for fast zero-VS-bloat Windows builds, with GitHub Actions CI covering both `ubuntu-latest` and `windows-latest`).
- **Next action:** Advance to `P01` (`B-0002 · Establish Rust workspace and offline CI checks`) on canonical branch `b-0002-establish-rust-workspace`.
