# BookGuard

Deterministic Rust market-data integrity, checksummed L2 order-book, and crash-safe replay engine. Independent offline numerical and checksum parity checks use Python.

**P01 · Offline Foundation (Ready).** `P00` bootstrap (`B-0001`) is approved and committed. Next job is `B-0002` (Rust workspace, toolchain, and offline CI checks). There is no release yet.

Start with the [roadmap](PLAN.md), [project context](docs/PROJECT-CONTEXT.md), [active bootstrap record](docs/phases/P00-bootstrap.md), [P01 foundation briefs](docs/phases/P01-foundation.md), and [working agreement](AGENTS.md). The [Git and release policy](docs/workflow.md) defines the branch, review, and reproducibility rules.

Read-only public market data only. No broker credentials, order execution, or redistributed exchange captures in Git. Offline tests and demos run on deterministic synthetic fixtures with zero network access.
