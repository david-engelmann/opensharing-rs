# AGENTS.md — opensharing-rs

`opensharing-rs` is the first native Rust server, async client crate, and CLI implementing the Linux Foundation OpenSharing v2 protocol (`OpenSharing-IO/OpenSharing`) for zero-copy credential-vended sharing of `AgentSkill`, `Model`, `Volume`, and `Table` assets.

## Workspace Layout
- `crates/opensharing-proto`: Typed Serde models, validation rules, `.share` profile loader, pagination, and errors.
- `crates/opensharing-server`: MinIO-style self-hosted Axum server backed by `shares.toml` ACLs and `object_store`.
- `crates/opensharing-client`: Async Rust client supporting `.share` profiles, pagination, credential caching, and direct storage fetches.
- `crates/opensharing-cli`: `opensharing` binary (`serve`, `ls`, `inspect`, `pull`, `mount`, `verify`, `capture`, `eval-fetch`).

See `ROADMAP.md` for the completed baseline, toolchain notes, and Milestone 2/3 handoff checklist.
