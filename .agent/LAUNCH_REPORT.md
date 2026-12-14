# `opensharing-rs` v0.1.0 Launch-Readiness Report

**Date:** 2026-12-13  
**Verdict:** **Ready with known limitations**

---

## 1. Pre-Run Baseline
- `cargo fmt --all -- --check`: PASS (`exit 0`)
- `cargo clippy --workspace --all-targets --offline -- -D warnings`: PASS (`exit 0`)
- Live Databricks prior capture (`tests/conformance/databricks_live/databricks_live.json`) showed:
  - `list_shares`, `get_share`, `list_all_tables`, `list_schemas`, `list_tables`, Parquet-mode `get_table_metadata` & `query_table`: `200 OK`
  - `head_table_version` (`HEAD .../version`): `404` (`null` body; Databricks only serves `GET .../version`)
  - `vend_table_credentials`: `501 NOT_IMPLEMENTED` (`DS_UNSUPPORTED_OPERATION: R2TempCredentials`)
  - `list_volumes`: `200` with `{}` (omitting `items`)
  - `list_models`, `list_skills`: `404 ENDPOINT_NOT_FOUND`
  - Error envelopes used `error_code` + `details[]` (`google.rpc.ErrorInfo`) instead of `errorCode`
  - Scrubber regex `[^&\s]+` truncated JSON/NDJSON string closures on signed URLs
  - Modern Databricks tables with Deletion Vectors failed `DS_UNSUPPORTED_DELTA_TABLE_FEATURES` in Parquet mode

---

## 2. Changes by File

### Protocol & Scrubber (`crates/opensharing-proto`)
- [Cargo.toml](crates/opensharing-proto/Cargo.toml): Added crate metadata (`description`, `readme`, `documentation`, `rust-version.workspace`) and `proptest` dev-dependency.
- [src/vcr.rs](crates/opensharing-proto/src/vcr.rs): Fixed query-param redaction regex (`[^&\s"'\}\],;\\]+`), added JWT, email, R2 32-hex account ID, `dapi*`, and Databricks workspace host scrubbing.
- [src/error.rs](crates/opensharing-proto/src/error.rs): Added `ErrorInfoDetail`, `#[serde(alias = "error_code")]` and `details` on `ProtocolErrorResponse`, `ds_error_code()`, and `remediation_hint()` (surfacing `metadata["tableFeatures"]`).
- [src/pagination.rs](crates/opensharing-proto/src/pagination.rs): Changed `ListResponse<T>.items` to `#[serde(default = "Vec::new")]`.
- [src/credentials.rs](crates/opensharing-proto/src/credentials.rs): Added `access_modes` on `TemporaryCredentialsRequest`.
- [src/models.rs](crates/opensharing-proto/src/models.rs) & [src/lib.rs](crates/opensharing-proto/src/lib.rs): Added `DEFAULT_DELTA_CAPABILITIES`, `PARQUET_CAPABILITIES`, `DeltaSharingCapabilities`, `DeltaProtocol`, `DeltaMetadata`, `DeletionVectorDescriptor`, `DeltaAddAction`, `DeltaRemoveAction`, `DeltaCdfAction`, `DeltaSingleAction`, `TableChangeType`, `ResolvedTableFile`, `TableChangesRequest`, `TableQueryRequest` timestamp/capability/end-stream fields, explicit `{}` serialization on `format.options`/`deltaMetadata.configuration`, and 5 `proptest!` property suites.

### Client & Delta Reader (`crates/opensharing-client`)
- [Cargo.toml](crates/opensharing-client/Cargo.toml): Added `parquet`, `arrow-array`, `arrow-schema`, `arrow-select`, `arrow-json`, `roaring`, `z85`, `crc32fast`, `proptest` dev-dep, and crate metadata.
- [src/delta_reader.rs](crates/opensharing-client/src/delta_reader.rs): Implemented Arrow/Parquet decoding, inline Z85 + external CRC32-framed Roaring64 Deletion Vector filtering, `delta.columnMapping.mode` (`name`/`id`) translation, partition column injection, and `is_internal_delta_column` / `strip_internal_delta_columns` row-tracking helpers.
- [src/cloud_storage.rs](crates/opensharing-client/src/cloud_storage.rs): Fixed Cloudflare R2 URI parsing for `r2://<bucket>@<account>.r2.cloudflarestorage.com/<prefix>` and `r2://<bucket>/<prefix>`.
- [src/error.rs](crates/opensharing-client/src/error.rs): Added `hint: Option<String>` on `ClientError::Api` and `ClientError::Other`.
- [src/client.rs](crates/opensharing-client/src/client.rs) & [src/lib.rs](crates/opensharing-client/src/lib.rs): Added `ResponseFormatMode`, `read_table_rows`, `query_table_changes`, `get_table_version_at_timestamp`, `discover_capabilities` (404 tolerance), `pull_asset` `accessModes: ["dir"]` with automatic `501 -> url` fallback, `query_table` resolved URL helper, updated `capture_conformance_cassette` (up to 3 tables, `GET /version`, `GET /changes`, Delta & Parquet modes), runnable doc-tests, and `proptest!` fuzzing on DVs and column mapping.

### Server (`crates/opensharing-server`)
- [Cargo.toml](crates/opensharing-server/Cargo.toml): Added `object_store` AWS/S3/R2 signing deps (`url`, `percent-encoding`) and crate metadata.
- [src/config.rs](crates/opensharing-server/src/config.rs) & [src/state.rs](crates/opensharing-server/src/state.rs): Added `StorageBackendConfig` (`[[storage_backends]]`), `TableVersionConfig`, `TableConfig.configuration`, and `TableConfig.history`.
- [src/storage.rs](crates/opensharing-server/src/storage.rs): Added S3/R2/MinIO `AmazonS3Builder` + `PrefixStore` + `Signer` presigned URLs, plus `head_object_size` and byte-range `open_object_range`.
- [src/router.rs](crates/opensharing-server/src/router.rs) & [src/lib.rs](crates/opensharing-server/src/lib.rs): Added unauthenticated `GET /healthz`, `GET /version?startingTimestamp`, `GET .../changes`, Delta/Parquet format negotiation (`delta-sharing-capabilities`), `jsonPredicateHints` Hive partition pruning, conditional `endStreamAction`, `deltaProtocol.minReaderVersion = 1` when no reader features are active, RFC 9110 HTTP `Range` (`206 Partial Content`, `Accept-Ranges: bytes`, `Content-Length`) for `fsspec`/`pyarrow` seeks, and runnable doc-tests.

### CLI, Fixtures, Tests & Release Engineering
- [crates/opensharing-cli/src/main.rs](crates/opensharing-cli/src/main.rs) & [Cargo.toml](crates/opensharing-cli/Cargo.toml): Added `query` (`--output json|jsonl|table`, `--include-internal-columns`), `changes`, extended `verify --profile`, tolerant `ls`, exit-code documentation (`0`, `1`, `2`), clean `value_name`s / backtick-clean rustdoc, and crate metadata.
- [crates/opensharing-cli/tests/e2e_integration.rs](crates/opensharing-cli/tests/e2e_integration.rs): Expanded to 9 E2E integration tests covering Delta + Deletion Vectors + Column Mapping + Partitions, `startingTimestamp`, `GET .../changes`, `jsonPredicateHints`, `StorageBackendConfig` (S3/R2/MinIO), offline mock S3 `ListObjectsV2` + SigV4 presigned URL Parquet read + `GET /healthz`, Databricks mock compatibility (`{}`, 404, 501->URL fallback, `ErrorInfo` hints), and CLI `query`/`changes`/`verify` (`--output table|jsonl`).
- [tests/conformance/conformance.rs](tests/conformance/conformance.rs) & [tests/conformance/databricks_live/databricks_live.json](tests/conformance/databricks_live/databricks_live.json): Planted all secret classes using synthetic test IDs (tokens, AWS keys, JWTs, signed URLs, emails, R2 account IDs, AWS/Azure/GCP Databricks hosts) and strictly typed-checked all live interactions (31 interactions captured cleanly).
- [examples/tables/benchmark_scores/part-0000.parquet](examples/tables/benchmark_scores/part-0000.parquet), [examples/shares.toml](examples/shares.toml), [examples/shares.cloud.toml](examples/shares.cloud.toml), & [examples/sample.share](examples/sample.share): Real 3-row Parquet fixture (`model: string`, `score: double`, nullable), `delta.enableChangeDataFeed = "true"`, cloud backend reference config (S3/R2/MinIO via env vars), and `2035` profile expiry.
- [scripts/databricks/01_setup.sql](scripts/databricks/01_setup.sql), [02_run_capture.sh](scripts/databricks/02_run_capture.sh), [03_teardown.sql](scripts/databricks/03_teardown.sql), [scripts/check_secrets.sh](scripts/check_secrets.sh), [scripts/verify_python_client.sh](scripts/verify_python_client.sh).
- [.gitignore](.gitignore), [Cargo.toml](Cargo.toml), [deny.toml](deny.toml), [Dockerfile](Dockerfile) (`curl` + `HEALTHCHECK`), [.github/workflows/ci.yml](.github/workflows/ci.yml), [.github/workflows/release.yml](.github/workflows/release.yml) (cross-platform release binaries + `publish-crates` job with `rust-lang/crates-io-auth-action@v1` OIDC Trusted Publishing on `release` environment, `workflow_dispatch` `dry_run`, and bootstrap `CARGO_REGISTRY_TOKEN` fallback), [.github/ISSUE_TEMPLATE/](.github/ISSUE_TEMPLATE/), [.github/PULL_REQUEST_TEMPLATE.md](.github/PULL_REQUEST_TEMPLATE.md), [CHANGELOG.md](CHANGELOG.md), [COMPATIBILITY.md](COMPATIBILITY.md), [CONTRIBUTING.md](CONTRIBUTING.md), [SECURITY.md](SECURITY.md), [README.md](README.md) (badges + Mermaid architecture), [ROADMAP.md](ROADMAP.md).

---

## 3. Verification Evidence

| Check | Command | Result |
|---|---|---|
| Formatting | `cargo fmt --all -- --check` | **PASS** (`exit 0`) |
| Lints (`clippy`) | `cargo clippy --workspace --all-targets --offline -- -D warnings` | **PASS** (`exit 0`, 0 warnings) |
| Documentation | `RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps --offline` | **PASS** (`exit 0`, 0 warnings) |
| Workspace Tests | `cargo test --workspace --offline` | **PASS** (42/42 passed: `opensharing-proto` 16/16 incl. 5 proptests, `opensharing-client` 7/7 incl. 1 proptest, `opensharing-server` 2/2, `conformance` 3/3, `e2e_integration` 9/9, doc-tests 5/5) |
| Fresh-Clone Check | Rsync clean copy to `/tmp/opensharing_fresh_clone` (excluding `target/`, `.venv/`, `.git/`) + README quickstart + full `/verify` + `check_secrets.sh` | **PASS** (`FRESH_CLONE_OK`, `exit 0`, all 35 tests + all quickstart CLI commands passed; temp dir removed) |
| Python Reference Client | `./scripts/verify_python_client.sh` (`delta-sharing` Python `SharingClient`, `load_as_pandas`, `load_table_changes_as_pandas`) | **PASS** (`exit 0`, 3 snapshot rows + 3 CDF rows matched) |
| Crate Packaging | `cargo package -p opensharing-proto --allow-dirty --offline` & `cargo package --workspace --allow-dirty --no-verify --offline` | **PASS** (`exit 0`; downstream crates require `--no-verify` prior to publishing `opensharing-proto` to crates.io) |
| Supply Chain (`deny`) | `cargo deny check` | **PASS** (`advisories ok, bans ok, licenses ok, sources ok`) |
| Supply Chain (`audit`) | `cargo audit --ignore RUSTSEC-2026-0194 --ignore RUSTSEC-2026-0195` | **PASS** (`exit 0`, 3 allowed unmaintained transitive warnings: `chrono`, `humantime`, `rustls-pemfile`) |
| Workflow Lint | `actionlint .github/workflows/ci.yml .github/workflows/release.yml` | **PASS** (`exit 0`, 0 issues) |
| Panic / `unwrap()` Audit | `rg -n "todo!\(\|unimplemented!\(\|\.unwrap\(" crates/*/src/` | **PASS** (0 `todo!`/`unimplemented!`; every `.unwrap(` is inside `#[cfg(test)]`) |
| Secret Leak Scan | `./scripts/check_secrets.sh` | **PASS** (`Secret-leak check passed`) |

---

## 4. Live Databricks Sessions & Teardown Proof

All live work used Databricks CLI profile `explorer`, Serverless SQL Warehouse `569bedf228f62f15` (`explorer-wh`, never modified or stopped), and metastore `79eae0a2-15aa-4d4d-a30c-a61f5738dc81` (workspace ID `7474650857898981`), with one-time `.share` profiles stored outside the repo under `0600` permissions and deleted immediately upon teardown.

1. **Session 1 (161.3s):** Provisioned `opensharing_demo.core.{benchmark_scores, default_modern_table}`, captured 24 interactions (`3/3` conformance pass), confirmed `ls agent_hub.core` (`models: false, skills: false, tables: true, volumes: true`), and discovered Databricks rejecting `v2checkpoint, catalogmanaged` (`DS_UNSUPPORTED_DELTA_TABLE_FEATURES`) even when `deletionvectors` + `columnmapping` were accepted.
2. **Session 2 (275.3s):** Provisioned 3 tables (`benchmark_scores`, `dv_cm_table` with live `UPDATE`/`DELETE` Deletion Vectors + `delta.columnMapping.mode='name'`, and untouched `default_modern_table` with `catalogManaged` advertised in `readerfeatures`):
   - **Capture:** 31 scrubbed interactions saved to [tests/conformance/databricks_live/databricks_live.json](tests/conformance/databricks_live/databricks_live.json); `./scripts/check_secrets.sh` and `conformance` (`3/3`) passed.
   - **`dv_cm_table` (`opensharing query --format delta`):** `exit 0` — decoded exact 2 surviving rows (`id=1, model_name="alpha", eval_score=0.81` and `id=3, model_name="gamma", eval_score=0.95`), proving live Deletion Vectors + Column Mapping interoperability.
   - **`benchmark_scores`:** `--format parquet` (`exit 0`, 3 rows), `--version 1 --format delta` (`exit 0`, 3 rows), `pull` (`501 DS_UNSUPPORTED_OPERATION -> url` fallback verified).
   - **`default_modern_table`:** Databricks returned `400 DS_UNSUPPORTED_DELTA_TABLE_FEATURES: Table features v2checkpoint, catalogmanaged` even when advertised in `readerfeatures`, confirming a Databricks OpenSharing server limitation for external recipients on `catalogManaged` tables in this workspace/R2 location.
   - **Teardown Proof (verified after Session 2):**
     - All statements in `03_teardown.sql` (`DROP SHARE`, `DROP RECIPIENT`, `DROP TABLE`s, `DROP SCHEMA CASCADE`, `DROP CATALOG CASCADE`) returned `OK`.
     - Temp `.share` and pull directories removed.
     - `databricks metastores update 79eae0a2-15aa-4d4d-a30c-a61f5738dc81 --delta-sharing-scope INTERNAL` reset (`delta_sharing_scope: "INTERNAL"`, token lifetime `86400`).
     - `databricks shares list -p explorer -o json` -> `[]`
     - `databricks recipients list -p explorer -o json` -> `[]`

---

## 5. Remaining Gaps (Ranked by Launch Impact)

1. **Databricks UC `catalogManaged` + `v2Checkpoint` Open Sharing (High impact — Upstream Databricks):** Untouched UC default managed tables retain `catalogManaged` and `v2Checkpoint`, which Databricks OpenSharing rejects for open recipients (`400 DS_UNSUPPORTED_DELTA_TABLE_FEATURES`). Dropping `catalogManaged` and `v2Checkpoint` (`ALTER TABLE ... DROP FEATURE ...`) unblocks live `responseformat=delta` reads immediately.
2. **Transitive `quick-xml 0.38.4` Advisories (`RUSTSEC-2026-0194`, `RUSTSEC-2026-0195`) (Medium):** `object_store 0.12.5` pins `quick-xml = "0.38.0"`; only S3/Azure XML responses from operator-configured or vended cloud endpoints touch it. Track `object_store` upgrade to drop `deny.toml` ignores.
3. **Live Cloud Tests for AWS S3 / Azure ADLS / GCP GCS Credentials (Medium):** Client `PrefixStore` builders and server S3/R2/MinIO `Signer` configs are verified via offline unit/E2E tests only (live sandbox had Cloudflare R2 only).
4. **Live Databricks Models & AgentSkills Sharing (Low):** Open-recipient endpoints return `404 ENDPOINT_NOT_FOUND` on Databricks; client reports capabilities cleanly (`models: false, skills: false`), and full server/client flows are verified against `opensharing-server`.
5. **Server Dynamic STS / R2 Token Minting (Low):** `opensharing-server` vends HMAC-scoped `/_opensharing_storage` tokens and S3/R2/MinIO pre-signed object URLs rather than calling AWS STS `AssumeRole`.

---

## 6. Things Only David Can Do

1. Review the uncommitted working tree (`git status --short`), commit, and push to GitHub.
2. Tag `v0.1.0` (`git tag v0.1.0 && git push --tags`) when ready to trigger `.github/workflows/release.yml` binary builds.
3. **CI/CD & `crates.io` Trusted Publishing Bootstrap:**
   - GitHub `release` environment on `david-engelmann/opensharing-rs` was created via browser automation (host-verified on `github.com`).
   - Verified on `crates.io` that none of `opensharing-proto`, `opensharing-server`, `opensharing-client`, or `opensharing-cli` are published yet, and `crates.io` requires a crate to exist before Trusted Publishing can be configured per crate (`/crates/<name>/settings`).
   - Run the one-time initial `0.1.0` publish (`cargo publish` in dependency order with an API token, or set temporary `CARGO_REGISTRY_TOKEN` in the `release` environment), then attach GitHub Trusted Publishing (`release.yml`, environment `release`) on each crate's `crates.io` Settings page for all subsequent releases. (Note: `opensharing-rs` is a pure Rust workspace with no Python/PyPI package.)
4. Optionally test live S3 STS / Azure SAS / GCS OAuth shares if credentials become available.

---

## 7. Open Decisions & Recommendations

- **DECISION 1 — Ship `0.1.0` now with `deny.toml` ignoring `RUSTSEC-2026-0194` & `RUSTSEC-2026-0195` on transitive `object_store -> quick-xml 0.38.0`?**
  - **Recommendation:** **Yes.** `object_store 0.12.5` does not parse untrusted third-party XML; document the upstream pin (already in `deny.toml` and `SECURITY.md`) and upgrade when `object_store` bumps `quick-xml >= 0.41.0`.
- **DECISION 2 — Ship `0.1.0` documenting Databricks `catalogManaged` / `v2Checkpoint` open-sharing rejection as a known limitation?**
  - **Recommendation:** **Yes.** Live capture proved `opensharing-client` cleanly negotiates `responseformat=delta` and reads Deletion Vectors + Column Mapping once `catalogManaged` / `v2Checkpoint` are dropped, and surfaces exact SQL remediation hints when encountered.
- **DECISION 3 — Hide Databricks internal `delta.enableRowTracking` hidden columns (`_row-id-col-*`, `_row-commit-version-col-*`) in `opensharing query` output?**
  - **Implemented:** Hidden by default in `opensharing query` CLI output via `is_internal_delta_column`, with `--include-internal-columns` opt-in; library helper `strip_internal_delta_columns` strips them unless declared in `schemaString`.
