# BookGuard agent instructions

Read `PLAN.md`, the current phase in `docs/phases/`, and `docs/workflow.md` before edits. One approved job per canonical branch (`b-XXXX-...`), Conventional Commit and PR title with `[B-XXXX]`, and owner-approved integration onto `main`. No direct `main` edits after `B-0001`. No `Co-Authored-By` trailers. Respect the owner's permissions and scope decisions.

## Model routing

- Coordinator and routine critique — `antigravity` / `gemini-4-neon` / `thought_level=high`. Use a fresh session for routine critique when warranted.
- Builder — `antigravity_2` / `gemini-4-neon` / `thought_level=high`. Reserve `xhigh` for difficult escalations.
- Critical review — `codex` / `gpt-6.3-astra` / `reasoningEffort=high`. Keep the brief narrow and read-only. No silent model substitutions.

Before delegation check provider capabilities, report job ID, base SHA, file ownership, routing, and verification checks. Use self-contained briefs without private data or full thread history. When delegating builds, use isolated worktrees (`isolation: "worktree"`) from verified `main` / `origin/main`; treat tool-assigned `t3/...` branches as local aliases only and publish verified commits onto the canonical allocated branch (`b-XXXX-...`). Never edit shared files concurrently. Never push directly to `main`, auto-merge, force-push, or rewrite published history.

## Engineering & safety boundaries

- `#![forbid(unsafe_code)]` across all internal crates in `v0.x`.
- Keep the core engine (`book`, `checksum`, `state`, `journal`, `replay`, `fault`) strictly synchronous, deterministic, and pure Rust; isolate async networking (`tokio`, WebSocket) to the exchange adapter crate/module.
- Offline tests are the default (`cargo test` must pass with zero internet access using deterministic synthetic fixtures). Live public feed tests are strictly opt-in (`--live` or `#[ignore]`), read-only, unauthenticated, and never place orders or store credentials.
- Never commit raw live exchange captures, secrets, or personal data. Keep synthetic fixtures small, self-generated, and explicitly labeled.
- Reserve Astra critical review for material correctness risks: exact decimal & CRC32 formatting parity, state-machine safety invariants (no output emitted while `Invalidated`), torn-tail crash recovery, and benchmark methodology fairness.
- No agent can push to `main`, merge a PR, create a release tag, or spend money without explicit owner approval.
