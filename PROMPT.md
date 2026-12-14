Read `AGENTS.md`, `SPEC.md`, `examples/shares.toml`, and all files under `.agent/rules/` before modifying code.

Execute **Milestone 1** for `opensharing-rs` completely offline ($0 cloud spend): the first native Rust server, async client crate, and CLI implementing the Linux Foundation OpenSharing v2 protocol (`OpenSharing-IO/OpenSharing`) for zero-copy credential-vended sharing of `AgentSkill`, `Model`, `Volume`, and `Table` (Delta/Iceberg/Parquet) assets.

### Execution Steps
1. **Verify upstream spec & plan:** If internet access is available, inspect `OpenSharing-IO/OpenSharing` (`spec/protocols/AGENT_SKILLS.md`, `ML_MODELS.md`, `VOLUMES.md`, `TABLES.md`, `CREDENTIALS.md`) to verify exact URL paths and JSON keys; otherwise follow `.agent/rules/02-domain-spec.md` strictly. Produce a concise Implementation Plan artifact and confirm `cargo check --workspace` passes after adding `object_store`, `uuid`, `url`, and `tempfile` as needed.
2. **Implement `opensharing-proto`:**
   - Exact OpenSharing v2 Serde models with strict field validation (`AgentSkill` name regex/64-char limit, description 1024-char limit, compatibility 500-char limit, `Model` + `ModelVersion` lifecycle status, `Volume`, `Table` metadata + ndjson file actions, Global Distribution metadata fields, `.share` profile parser, and pagination envelopes).
3. **Implement `opensharing-server`:**
   - MinIO-style self-hosted Axum server backed by `shares.toml` recipient bearer-token ACLs and `object_store` (local filesystem + S3/R2/MinIO architecture).
   - Case-insensitive `{share}`, `{schema}`, and asset name routing.
   - Full list/get/metadata endpoints for all 4 asset types plus scoped temporary credential vending (`POST .../skills/{skill}/temporary-skill-credentials`, `POST .../models/{model}/versions/{version}/temporary-model-credentials`, volume credentials, and table query ndjson).
   - For local storage mode, implement HMAC-signed short-lived scoped URLs/tokens served from an isolated storage handler enforcing strict `storageLocation` prefix confinement (blocking path traversal and cross-share reads).
4. **Implement `opensharing-client` & `opensharing-cli`:**
   - Async Rust client loading `.share` profiles, handling `maxResults`/`pageToken` pagination, fetching temporary credentials, and downloading assets directly from vended storage endpoints.
   - Wire CLI commands: `serve`, `ls`, `inspect`, `pull`, `mount` (materializes governed `SKILL.md` bundles into target coding-agent folders with SHA-256 `opensharing.lock` verification, atomic writes, and path-traversal rejection), and `eval-fetch` (gated benchmark/eval retrieval emitting structured JSONL audit logs with no unintended persistent cache).
5. **Test & Verify:**
   - Add an HTTP VCR scrubbing/conformance harness under `tests/conformance/` ready for Milestone 2 live Databricks captures.
   - Write end-to-end offline integration tests spinning up `opensharing-server` on an ephemeral port and exercising all 4 asset types via `opensharing-client` and CLI, plus negative security tests (401 bad token, 403 unauthorized share, path traversal, expired credential, tampered lockfile hash).
   - Update `README.md` with quickstart server/client/`mount` examples.
   - Run `/verify` and `/milestone-1-check`, fix every warning, and deliver a Walkthrough artifact with real test results.
