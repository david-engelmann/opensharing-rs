# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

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
