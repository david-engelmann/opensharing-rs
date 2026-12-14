# `opensharing-rs` Engineering Roadmap & Fleet Handoff Record

> **Cold-Start Fleet Boot Sequence (Read First)**
> 1. Read `AGENTS.md`, `SPEC.md`, `ROADMAP.md` (this file), and `.agent/rules/*.md`.
> 2. On this macOS host, **always prepend `$HOME/.cargo/bin` to `PATH`** (`export PATH="$HOME/.cargo/bin:$PATH"`) if Homebrew's `rustc` conflicts with `rustup`.
> 3. Run `cargo fmt --all -- --check && cargo clippy --workspace --all-targets --offline -- -D warnings` (works inside sandbox).
> 4. Run `cargo test --workspace --offline` (requires loopback `127.0.0.1` port binding outside network-restricted sandboxes).
> 5. Pick up from the next `[ ]` item in **Milestone 2** below. Do not re-implement Milestone 1 or 1.5.

---

## 1. Current Baseline (Completed & Verified Offline)

### Milestone 1 — Core Protocol, Server, Client, CLI (`[x] Complete`)
- **`crates/opensharing-proto`**:
  - Wire models (`Share`, `GetShareResponse`, `Schema`, `Table`, `Volume`, `Model`, `ModelVersion`, `AgentSkill`, `GlobalDistribution`, `TemporaryCredentials`, `ProtocolErrorResponse`, `Lockfile`).
  - Strict validation (`AgentSkill` name regex `1..=64` `[a-z0-9-]`, description `<= 1024`, compatibility `<= 500`, `validate_storage_location`, `validate_relative_path`, `TemporaryCredentials::validate`, `parse_skill_frontmatter`).
  - Table NDJSON (`protocol`, `metaData`, `file`, `endStreamAction`), `.share` profile parser, `maxResults`/`pageToken`/`nextPageToken` pagination, and shared `vcr` scrubber/cassette types.
- **`crates/opensharing-server`**:
  - `shares.toml` config & recipient ACLs with case-insensitive `{share}`, `{schema}`, and asset routing.
  - `object_store::local::LocalFileSystem` storage confinement with canonical root checks blocking traversal and symlink escapes.
  - Endpoints for Shares, Schemas, Tables (`version`, `metadata`, `query`, `temporary-table-credentials`), Volumes, Models/ModelVersions (`409 Conflict` when not `READY`), AgentSkills, Global Distribution `preferredRegion` selection, and isolated `/_opensharing_storage/{scope_id}/objects` authenticated solely via short-lived HMAC-SHA256 scoped tokens.
- **`crates/opensharing-client` & `crates/opensharing-cli`**:
  - `OpenSharingClient` with `.share` profile loading, auto-pagination, proactive credential caching/refresh, `pull_asset`, `mount_skill`, and zero-persistent-cache `eval_fetch` (JSONL audit logs).
  - `opensharing` binary commands: `serve`, `ls`, `inspect`, `pull`, `mount`, `eval-fetch`.
- **`tests/conformance` & `crates/opensharing-cli/tests/e2e_integration.rs`**:
  - Scrubbed VCR sample cassette (`tests/conformance/fixtures/opensharing_v2_sample.json`) + full E2E & negative security suite (`401`, `403`, cross-scope token reuse, expired credential, path traversal, symlink escape, tampered `opensharing.lock`).

### Milestone 1.5 — Production Hardening & Self-Verification (`[x] Complete`)
- **Security & Auth**:
  - `HashedRecipient` in `opensharing-server/src/state.rs`: bearer tokens hashed to `[u8; 32]` SHA-256 at startup and checked across all recipients via `subtle::ConstantTimeEq`.
  - Proactive `.share` `expirationTime` check in `OpenSharingClient::from_profile`.
  - Safe URL segment percent-encoding (`encode_segment` / `encode_rel_path`) across all client paths.
  - `SKILL.md` YAML frontmatter validation (`parse_skill_frontmatter` + name match) before finalizing `mount_skill`.
- **Performance & Resilience**:
  - Streaming object downloads via `axum::body::Body::from_stream(result.into_stream())` and `(size, mtime)`-cached streaming SHA-256 computation in `opensharing-server/src/storage.rs`.
  - Crash-safe backup-and-swap directory replacement in `mount_skill_with_options`.
  - `reqwest` connect/request timeouts (`10s` / `60s`), Axum `2 MiB` request body limit, and graceful `Ctrl-C` shutdown in `opensharing_server::serve`.
- **Protocol & CLI Additions**:
  - `HEAD .../tables/{table}/version` and `Delta-Sharing-Capabilities` header echoing.
  - `opensharing mount --update-lock`
  - `opensharing verify --lock opensharing.lock` (offline disk-vs-lockfile integrity check)
  - `opensharing capture --profile <file> --out <cassette.json>` (live auto-scrubbing VCR recorder)

---

## 2. File & Architecture Map

| Crate / Path | Responsibility | Key Entry Points |
|---|---|---|
| `crates/opensharing-proto/src/` | Models, validation, NDJSON, VCR scrubber, lockfile | `lib.rs`, `models.rs`, `credentials.rs`, `path.rs`, `vcr.rs` |
| `crates/opensharing-server/src/` | Axum server, hashed ACLs, HMAC signing, `object_store` | `lib.rs`, `router.rs`, `state.rs`, `storage.rs`, `signing.rs`, `config.rs` |
| `crates/opensharing-client/src/` | Async client, cred cache, `mount`, `verify`, `eval_fetch`, `capture` | `lib.rs`, `client.rs`, `cache.rs`, `error.rs` |
| `crates/opensharing-cli/src/main.rs` | CLI binary `opensharing` | `serve`, `ls`, `inspect`, `pull`, `mount`, `verify`, `capture`, `eval-fetch` |
| `tests/conformance/` | VCR schema validation & live Databricks fixture dir | `conformance.rs`, `fixtures/`, `databricks_live/` |
| `crates/opensharing-cli/tests/` | Live ephemeral-server E2E, security, & concurrency tests | `e2e_integration.rs` |
| `examples/` | Local server config, `.share` profile, and 4 asset fixtures | `shares.toml`, `sample.share`, `skills/`, `tables/`, `volumes/`, `models/` |

---

## 3. Milestone 2 — Cloud Storage Backends & Live Databricks Interop (`[x] Complete`)

Target cloud budget: ~\$35 (per `DATABRICKS_CAPTURE.md`).

### 2A. Client Cloud Credential Consumption (`crates/opensharing-client`) — `[x] Complete`
- [x] Enabled `object_store` features `["fs", "aws", "azure", "gcp"]` in root `Cargo.toml` / `opensharing-client/Cargo.toml` (verified offline).
- [x] Implemented `build_scoped_cloud_store` in `crates/opensharing-client/src/cloud_storage.rs` supporting `awsTempCredentials` (`s3://`, `s3a://`), `r2Credentials` (`r2://`, `s3://`), `azureUserDelegationSas` (`abfs://`, `abfss://`, `https://`), and `gcpOauthToken` (`gs://`), each prefix-confined via `object_store::prefix::PrefixStore`.
- [x] Wired `list_storage_objects_with_location` / `fetch_storage_object_with_location` across `pull_asset`, `mount_skill_with_options`, and `eval_fetch`, plus offline unit tests for all 4 cloud providers.
- [x] Hardened `opensharing-proto` deserializers (`ModelVersion.version` as int or string, `TemporaryCredentials.expirationTime` as epoch ms or RFC3339, unknown NDJSON action tolerance) and upgraded `opensharing capture` to be fault-tolerant with per-endpoint `ProtoCheckResult` compatibility reporting.
- [x] Created zero-waste Databricks runbook & scripts (`scripts/databricks/01_setup.sql`, `02_run_capture.sh`, `03_teardown.sql`, updated `DATABRICKS_CAPTURE.md`).

### 2B. Live Databricks Capture & Zero-Copy Smoke Test (`tests/conformance/databricks_live/`) — `[x] Complete`
- [x] Run `scripts/databricks/01_setup.sql` on a Databricks Serverless SQL Warehouse and download `.share` profile.
- [x] Execute `./scripts/databricks/02_run_capture.sh /tmp/databricks.share` and inspect `protoChecks` output.
- [x] Test live `opensharing query` (Parquet + Deletion Vectors + Column Mapping + history) and `opensharing pull` (`501 -> url` fallback) against the Databricks share end-to-end.
- [x] Run `scripts/databricks/03_teardown.sql` immediately to keep spend < \$3.
- [x] Fix wire discrepancies surfaced in `protoChecks` (`error_code`+`details[]`, `{}` `items`, `GET /version`, `delta-sharing-capabilities`) and save the scrubbed fixture in `tests/conformance/databricks_live/`.

### 2C. Server S3 / R2 / MinIO Storage & Credential Vending (`crates/opensharing-server`) — `[x] Complete`
- [x] Replace the `RemoteStub` hook in `opensharing-server/src/storage.rs` with real `object_store::aws::AmazonS3Builder` / MinIO endpoint config from `shares.toml` (`[[storage_backends]]` + env var secret refs).
- [x] Implement real presigned URL generation (`object_store::signer::Signer::signed_url`) for `POST .../tables/{table}/query` file actions when backed by S3/R2/MinIO.
- [x] Serve scoped temporary credentials (local HMAC endpoints) and verify S3/R2/MinIO URL config resolution in E2E tests.
- [x] Verify compatibility against the reference open-source Python `delta-sharing` client via `scripts/verify_python_client.sh`.

### 2D. Live Databricks OpenSharing Capture & Parity (`tests/conformance/databricks_live/`) — `[x] Complete`
- [x] Provision Databricks catalog, share, recipient, Parquet baseline (`benchmark_scores`), DV+ColumnMapping table (`dv_cm_table`), and default UC table (`default_modern_table`).
- [x] Capture scrubbed cassette (`tests/conformance/databricks_live/databricks_live.json`) and verify zero secret leaks.
- [x] Inspect captured JSON for field differences vs `opensharing-proto` and document all measured gaps in `COMPATIBILITY.md`.
- [x] Strengthen `validates_all_databricks_live_cassettes` in `tests/conformance/conformance.rs` (zero `dapi*`, `AKIA*`, `ASIA*`, JWTs, R2 account IDs, or `*.databricks.*` hostnames remain).

---

## 4. Milestone 3 — Release Engineering & Ecosystem (`[x] Shipped v0.1.0`)

- [x] Add `proptest` property tests for `validate_relative_path`, `AgentSkill::validate`, `parse_skill_frontmatter`, `parse_ndjson`, `paginate`, `vcr::scrub_text`, `decode_inline_dv`, `decode_external_dv_slice`, and `parse_column_mapping`.
- [x] Implement `startingTimestamp` / `endingTimestamp`, `GET .../changes` (CDF), and `jsonPredicateHints` partition pruning for Delta/Parquet tables.
- [x] Run `cargo audit` and `cargo deny check` with `deny.toml` and wire them into `.github/workflows/ci.yml`.
- [x] Package crates (`cargo package --workspace --allow-dirty --no-verify`), add `Dockerfile`, and configure tag-triggered `.github/workflows/release.yml` with `rust-lang/crates-io-auth-action@v1` OIDC Trusted Publishing (`release` environment, dependency-ordered publish + fallback secret).
- [x] Push to GitHub, publish `0.1.0` crates on crates.io, configure OIDC Trusted Publishing (`release.yml`, environment `release`), tag `v0.1.0` with release binaries, and pass GitHub Actions CI + Release workflows.

---

## 5. Milestone 4 — `v0.2.0` Production Lakehouse & Zero-Copy Arrow (`[x] Complete`)

- [x] **Zero-copy Arrow & concurrent client reads (`opensharing-client`):** `read_table_batches`, `read_table_changes_batches`, `read_table_changes_rows`, `TableReadOptions` (`concurrency`, `columns`, `limit`), `delta.columnMapping.mode = "id"` + nested `Struct` remapping, typed partition column injection, internal Delta row-tracking `RecordBatch` stripping, and Parquet export (`write_batches_to_parquet`).
- [x] **Native Delta `_delta_log` server (`opensharing-server`):** Parse `_delta_log/<version>.json` directly for snapshots, time-travel versions/timestamps, inline/external Deletion Vectors, and `cdc`/`add`/`remove` Change Data Feed without manual `schema_string` or `history` config.
- [x] **Production config, cloud backends & observability (`opensharing-server`):** `signing_secret_env`, `bearer_token_env`, Azure ADLS (`abfs`/`abfss`/`az`) & GCP GCS (`gs`) `[[storage_backends]]`, and Prometheus `GET /metrics`.
- [x] **Power-user CLI (`opensharing-cli`):** `opensharing init`, `OPENSHARING_PROFILE` env fallback, `query --columns --predicate-hints --concurrency --out-parquet --output csv`, and `changes --decode`.

---

## 6. Milestone 5 — `v0.3.0+` Ecosystem & Enterprise Scale (`[ ] Planned`)

- [ ] **Query Engine & Language Bindings:** Apache DataFusion `TableProvider` crate (`opensharing-datafusion`) and Python/Polars native PyO3 extension using `opensharing-client`'s zero-copy Arrow `RecordBatch` pipeline.
- [ ] **Open Formats & Deletion/Equality Vectors:** Apache Iceberg metadata/manifest table reader alongside Delta Parquet + v2 checkpoint Parquet log compaction support.
- [ ] **Dynamic Cloud Credential Vending:** Live AWS STS `AssumeRole`, Cloudflare R2 scoped token minting, and Azure ADLS User Delegation SAS minting in `opensharing-server`.
- [ ] **Container & Observability Scale:** Multi-arch (`linux/amd64` + `linux/arm64`) GHCR container images and OpenTelemetry trace/metric export.
