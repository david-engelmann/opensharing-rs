# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.4.0] - 2026-12-28

### Added
- Visual launch overhaul with generated hero banner (`assets/hero.png`), social preview card (`assets/social-preview.png`), CLI terminal showcase (`assets/demo-terminal.svg`), and dark vector architecture diagram (`assets/architecture.svg`).
- Interactive GitHub Pages demo site (`docs/index.html`) deployed at `https://david-engelmann.github.io/opensharing-rs/` and wired into workspace `homepage` crate metadata.

### Changed
- Upgraded `roaring` from `0.11` to `0.12` (breaking public return type `RoaringTreemap` in `opensharing-client::delta_reader`), `base64` (`0.22` -> `0.23`), `toml` (`0.8` -> `1.2`), `uuid` (`1.30`), and `thiserror` (`2.0.27`).
- Upgraded GitHub Release workflow actions (`actions/download-artifact@v8`, `softprops/action-gh-release@v3`) and added `concurrency` cancellation to `.github/workflows/ci.yml` to prevent `macos-latest` queue starvation.

## [0.3.0] - 2026-12-21

### Changed
- Upgraded `object_store` from `0.12` to `0.14` (resolving transitive `quick-xml` advisories `RUSTSEC-2026-0194` & `RUSTSEC-2026-0195` and archived `rustls-pemfile` `RUSTSEC-2025-0134` — removed from `deny.toml`).
- Upgraded `arrow-array`, `arrow-schema`, `arrow-select`, `arrow-json`, and `parquet` from `59` to `60`.
- Upgraded `hmac` (`0.12` -> `0.13`), `sha2` (`0.10` -> `0.11`), and `chrono` (`0.4.46`).
- Upgraded GitHub Release workflow actions to Node 24-native versions (`actions/upload-artifact@v7`, `actions/download-artifact@v7`, `docker/setup-buildx-action@v4`, `docker/login-action@v4`, `docker/metadata-action@v6`, `docker/build-push-action@v7`), added `cmake` to the `Dockerfile` builder stage, and added `CC_aarch64_unknown_linux_gnu` for `aws-lc-sys` Linux ARM64 cross-compilation.
- Grouped `arrow-*`/`parquet` and `hmac`/`sha2` updates in `.github/dependabot.yml` and ignored `dtolnay/rust-toolchain` so MSRV `1.88` remains pinned.

## [0.2.0] - 2026-12-14

### Added
- **`opensharing-client`**:
  - Zero-copy Arrow `RecordBatch` table & Change Data Feed APIs (`read_table_batches`, `read_table_rows_with_options`, `read_table_changes_batches`, `read_table_changes_rows`, `TableReadOptions`, `TableBatchesResult`).
  - Concurrent multi-file & external Deletion Vector downloads (`TableReadOptions.concurrency`) with deterministic batch ordering.
  - `delta.columnMapping.mode = "id"` mapping (`PARQUET:field_id` -> `delta.columnMapping.id`), recursive nested `Struct` remapping, typed partition column injection (`integer`, `long`, `double`, `float`, `boolean`), column projection (`columns`), CDF metadata column injection (`append_cdf_metadata_columns`), internal Delta row-tracking `RecordBatch` stripping (`strip_internal_delta_columns_from_batch`), and Parquet export (`write_batches_to_parquet`).
- **`opensharing-server`**:
  - Native Delta Lake `_delta_log/*.json` transaction log reader (`delta_log` module): reconstructs protocol, schema, partition columns, active files, inline/external Deletion Vectors, time-travel snapshots (`version`/`timestamp`), and `GET .../changes` (CDF `cdc` + `add`/`remove`) directly from `_delta_log` without manual `schema_string` or `history` TOML entries.
  - Secret-free environment configuration (`server.signing_secret_env`, `recipients[].bearer_token_env`).
  - Azure ADLS (`abfs://`, `abfss://`, `az://`) and Google Cloud Storage (`gs://`) `[[storage_backends]]` support via `object_store`.
  - Unauthenticated Prometheus metrics exposition endpoint (`GET /metrics` / `ServerMetrics`).
- **`opensharing-cli`**:
  - Added `opensharing init` to scaffold `shares.toml`, `0600` `recipient.share` profiles with random tokens, and `data/`.
  - Added `OPENSHARING_PROFILE` environment variable fallback across profile-accepting commands.
  - Upgraded `opensharing query` (`--columns`, `--predicate-hints`, `--concurrency`, `--out-parquet`, `--output csv`) and `opensharing changes` (`--decode`, `--columns`, `--limit`, `--concurrency`, `--output`, `--include-internal-columns`).

## [0.1.0] - 2026-12-13

### Added
- **`opensharing-proto`**:
  - Strongly typed OpenSharing v2 and Delta Sharing models (`Share`, `Schema`, `Table`, `Volume`, `Model`, `ModelVersion`, `AgentSkill`, `TemporaryCredentials`, `ProtocolErrorResponse`, `DeltaSharingCapabilities`, `DeltaProtocol`, `DeltaMetadata`, `DeletionVectorDescriptor`, `TableChangesRequest`).
  - Dual compatibility decoding for Databricks error envelopes (`error_code` + `details[]` `google.rpc.ErrorInfo` with `dsError` remediation hints) and empty `{}` paginated list responses.
  - Strict path-traversal validation, `.share` profile expiry enforcement, deterministic `opensharing.lock` SHA-256 verification, and VCR secret/host/signature scrubbing (`scrub_text`, `scrub_cassette`).
- **`opensharing-client`**:
  - Async HTTP client with `.share` profile loading, bearer auth, automatic pagination, credential caching, and `responseformat=delta` / `parquet` capability negotiation (`delta-sharing-capabilities`).
  - Native Arrow/Parquet reader (`delta_reader`) with inline Z85 and external UUID-resolved Roaring64 Deletion Vector filtering, `delta.columnMapping.mode` (`name`/`id`) translation, and partition column injection.
  - Change Data Feed (`GET .../changes`), timestamp snapshot/version queries (`startingTimestamp`), provider capability discovery (`404` tolerance for optional Models/Skills), and automatic `501 -> url` fallback for `pull_asset`.
  - Direct cloud storage backends via `object_store` (`s3`, `s3a`, `r2` including `@<account>.r2.cloudflarestorage.com`, `gs`, `abfs`/`abfss`) and local scoped credential endpoint support.
- **`opensharing-server`**:
  - Self-hosted Axum OpenSharing v2 server backed by `shares.toml` ACLs, HMAC-SHA256 scoped tokens, and `object_store` (local filesystem, S3, Cloudflare R2, MinIO) with pre-signed object URLs.
  - History snapshot resolution (`timestamp`, `startingTimestamp`), Change Data Feed (`GET .../changes`), best-effort Hive partition pruning via `jsonPredicateHints`, and Delta/Parquet format negotiation.
- **`opensharing-cli`**:
  - Subcommands: `serve`, `ls`, `inspect`, `query`, `changes`, `pull`, `mount`, `verify`, `capture`, and `eval-fetch`.
  - Documented exit codes (`0` success, `1` runtime/protocol/integrity error, `2` CLI usage error) and actionable remediation hints.
- **Verification & Security Engineering**:
  - Offline VCR conformance fixtures + live scrubbed Databricks capture conformance suite, end-to-end server/client/CLI integration tests, `proptest` fuzz suites across all parsers/decoders, `scripts/check_secrets.sh`, `scripts/verify_python_client.sh`, `deny.toml`, `Dockerfile`, and GitHub Actions CI/Release workflows.
