# BookGuard development workflow

## Names that survive replanning

| Object | Example | Rule |
|---|---|---|
| Phase | `P01 · Offline foundation & exact book core` | Stable two-digit identifier, short outcome. Keep the same ID if reordered |
| Job | `B-0004 · Implement Kraken v2 CRC32 oracle` | One global sequence allocated by the coordinator, including fixes and releases |
| Branch | `b-0004-kraken-crc32-oracle` | Lowercase ID plus 2–5 descriptive words. One canonical branch per job; tool-specific local worktree aliases (`t3/...`) are local-only and must be published onto the canonical branch before PR/integration |
| PR title and final commit | `feat(checksum): implement Kraken v2 CRC32 oracle [B-0004]` | Same title, imperative summary, stable subsystem scope |
| Decision record | `D-0001 · Architecture and external oracle` | Short durable record in `docs/decisions/`. Supersede old decisions in place by reference |
| Release | `v0.1.0` | Annotated tag on the exact verified commit on `main` |

Reserve job IDs in `PLAN.md` or the active phase file before starting work. Bootstrap `B-0001` is the sole initial exception. Never recycle IDs. If a job moves phase, keep its ID. A review fix within scope stays on the same branch; a post-merge defect gets a new ID referencing the original.

Use `feat`, `fix`, `docs`, `test`, `refactor`, `perf`, `build`, `ci`, or `chore`. Use stable scopes: `repo`, `plan`, `book`, `checksum`, `state`, `journal`, `replay`, `fault`, `live`, `bench`, `cli`, `ci`, `release`. Avoid model names, phase numbers, dates, and vague summaries in final commit subjects.

## One reusable job brief

    ID and outcome
    Why this change matters
    Base commit and dependencies
    Files owned and interfaces that must stay stable
    Inputs, assumptions, reference examples and allowed data
    Required behaviour, failure cases and explicit exclusions
    Exact checks and expected results
    Risk level and independent review required
    Stop conditions, evidence to return and owner decision

Keep implementation, tests, documentation, and in-scope fixes together. Close a phase in its final substantive job unless a separate decision record is genuinely needed.

## Git history and integration

1. **Bootstrap (`B-0001`):** One owner-approved root commit on `main` establishing the repo rules, roadmap, and `P01` briefs. No tag.
2. **Pre-remote local development (before GitHub `origin` is attached):** Every job after `B-0001` still runs on its canonical branch (`b-XXXX-...`) from verified `main` with full offline checks passing, and integrates onto `main` only with owner approval.
3. **Post-remote GitHub PR flow (once `origin` is configured):** Branch from verified `origin/main`, push the canonical branch (`b-XXXX-...`), open one real GitHub PR per job, and let the owner squash-merge once on GitHub using the PR title as the final commit subject. Never push directly to `main`, auto-merge, force-push `main`, or rewrite published history.
4. **Hygiene checks:** Require approved job ID, canonical branch name, Conventional Commit title, no `Co-Authored-By` trailers, clean `cargo fmt --check`, `cargo clippy -- -D warnings`, offline `cargo test`, and no secrets or raw live captures in tracked files.

**Illustrative `main` history, oldest first**

    chore(repo): establish BookGuard project rules [B-0001]
    build(repo): establish Rust workspace and offline CI checks [B-0002]
    feat(book): implement exact decimal, time and L2 book types [B-0003]
    feat(checksum): implement Kraken v2 CRC32 oracle and Python parity [B-0004]

## Version and tag policy

- Keep phase numbers and software versions independent. No tags for bootstrap or routine jobs; use the full commit SHA to cite unreleased work.
- Start the Cargo workspace at `0.1.0-dev`. Inherit one workspace version across internal crates. Expose package version + git revision metadata from the CLI so untagged dev builds never masquerade as releases.
- Cut `v0.1.0` when `P02` delivers crash-safe capture and deterministic replay; `v0.2.0` when `P03` adds fault injection and the one-command offline demo; `v0.3.0` when `P04` adds live Kraken WS v2 verification and reproducible hot-path benchmarks.
- Before any release tag: verify `Cargo.toml`, `Cargo.lock`, CLI `--version`, `CHANGELOG.md`, and the intended annotated tag all match on a clean checkout of the exact `main` SHA, then wait for owner sign-off.
