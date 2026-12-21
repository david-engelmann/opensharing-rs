# Protocol & Client Compatibility Matrix

This document summarizes the measured compatibility of `opensharing-rs` (`0.3.0`) against:
1. **Live Databricks OpenSharing v2** (`*.opensharing.<region>.cloud.databricks.com`), captured in [tests/conformance/databricks_live/databricks_live.json](tests/conformance/databricks_live/databricks_live.json).
2. **Reference Python `delta-sharing` client** (`delta_sharing.SharingClient`, `load_as_pandas`, `load_table_changes_as_pandas`), verified via [scripts/verify_python_client.sh](scripts/verify_python_client.sh).
3. **Self-hosted E2E & unit tests** in [crates/opensharing-cli/tests/e2e_integration.rs](crates/opensharing-cli/tests/e2e_integration.rs).

Every difference is classified as **Supported**, **Fixed (Our Bug)**, **Databricks Limitation**, or **Out of Scope**.

---

## 1. Databricks OpenSharing v2 Interoperability

| Capability / Endpoint | Observed Behavior | Classification | `opensharing-rs` Handling |
|---|---|---|---|
| `GET /shares`, `GET /shares/{share}`, `GET /schemas`, `GET /all-tables`, `GET /tables` | `200 OK`; responses may include extra fields (`shareId`, `accessModes`, `storageLocation`) | **Supported** | Typed Serde models decode optional Databricks extensions cleanly |
| `GET .../tables/{table}/version` (`?startingTimestamp=`) | `200 OK` returning `Delta-Table-Version` header | **Supported** | Implemented in client and server; `capture` and `verify` use `GET` |
| `HEAD .../tables/{table}/version` | `404` with `null` body on Databricks | **Databricks limitation** | `opensharing-server` supports both `GET` and `HEAD`; `opensharing-client` uses `GET` |
| `GET .../metadata` & `POST .../query` (Parquet tables, `deletionVectors=false`) | `200 OK` with pre-signed storage URLs (`benchmark_scores`, 3 rows verified live) | **Supported** | Works in both `parquet` and `delta` negotiation modes |
| `GET .../metadata` & `POST .../query` (`deletionVectors=true`, `columnMapping=name`) | `200 OK` when `delta-sharing-capabilities: responseformat=delta;readerfeatures=deletionvectors,columnmapping,...` is sent (`dv_cm_table`, 2 post-`UPDATE`/`DELETE` rows verified live) | **Supported** | Sends capability header; decodes `deltaProtocol`/`deltaMetadata`/`deltaSingleAction`, applies Roaring64 DVs (inline Z85 + external `.bin`), and translates physical->logical column names |
| Databricks UC default managed tables (`catalogManaged` + `v2Checkpoint`) | `400 INVALID_PARAMETER_VALUE (DS_UNSUPPORTED_DELTA_TABLE_FEATURES)` even when `v2checkpoint,catalogmanaged` are sent in `readerfeatures` | **Databricks limitation** | Surfaces exact `tableFeatures` (`v2checkpoint, catalogmanaged`) and actionable SQL remediation hint (`ALTER TABLE ... DROP FEATURE ...`) |
| `GET .../tables/{table}/changes` (CDF) | `200 OK` on `benchmark_scores` (`startingVersion=0`); `400 DS_UNSUPPORTED_DELTA_TABLE_FEATURES` on tables whose shared history starts at a version with `catalogManaged`/`v2Checkpoint` | **Supported / Databricks limitation** | Client parses `add`, `remove`, and `cdf` actions; server serves `GET .../changes` with `startingVersion`/`endingVersion`/`startingTimestamp`/`endingTimestamp` |
| `POST .../temporary-table-credentials` (`accessModes: ["dir"]`) on Cloudflare R2 | `501 NOT_IMPLEMENTED` (`DS_UNSUPPORTED_OPERATION: R2TempCredentials`) | **Databricks limitation** | Client automatically falls back to pre-signed URL query mode and reports `"accessMode": "url"` |
| `GET .../volumes` (empty result) | `200 OK` with body `{}` (omitting `items`) | **Fixed (Our bug)** | `ListResponse<T>.items` defaults missing `items` to `vec![]` |
| `GET .../models`, `GET .../skills` | `404 ENDPOINT_NOT_FOUND` on open-recipient Databricks endpoints | **Databricks limitation** | `discover_capabilities` and `opensharing ls` report `models: false, skills: false` instead of erroring |
| Error envelopes (`400`/`401`/`403`/`404`/`501`) | Uses `error_code` + `details[]` (`google.rpc.ErrorInfo` with `dsError`) instead of spec `errorCode` | **Fixed (Our bug)** | `ProtocolErrorResponse` accepts both `errorCode` and `error_code`, extracts `ErrorInfo`, and maps codes to remediation hints |

---

## 2. Reference Python `delta-sharing` Client vs `opensharing-server`

Verified with [scripts/verify_python_client.sh](scripts/verify_python_client.sh) against `opensharing serve --config examples/shares.toml`:

| Operation | Status | Fix / Implementation Notes |
|---|---|---|
| `SharingClient.list_shares()` | **Supported** | Returns `['agent_hub']` |
| `SharingClient.list_all_tables()` | **Supported** | Returns `['agent_hub.core.benchmark_scores']` |
| `delta_sharing.load_as_pandas(...)` | **Fixed -> Supported** | Fixed `opensharing-server` HTTP byte-range serving (`Range` / `206 Partial Content` / `Accept-Ranges: bytes`), capability response (`responseformat=parquet` when client negotiates `delta,parquet`), conditional `endStreamAction`, and explicit `format.options: {}` |
| `delta_sharing.load_table_changes_as_pandas(...)` | **Supported** | Verified 3 rows with `_commit_version` and `_commit_timestamp` columns |

---

## 3. Cloud Storage Backends & Out-of-Scope Items

- **AWS S3, Azure ADLS (`abfs://`/`abfss://`), GCP GCS (`gs://`) client reads:** Verified offline via unit tests using `object_store::prefix::PrefixStore`. **Unverified live** in this release because the test workspace provisioned Cloudflare R2 only.
- **S3 / R2 / MinIO server storage (`[[storage_backends]]`):** `opensharing-server` configures `AmazonS3Builder` + `PrefixStore` + `Signer` presigned URLs (verified offline via `AssetStorage::from_location_with_backends` unit/E2E tests). Live AWS STS `AssumeRole` / R2 dynamic token minting on the server is **Out of scope** for `0.1.0` (server uses HMAC-scoped `/_opensharing_storage` endpoints and presigned URLs).
- **Iceberg table decoding:** Metadata and format enums exist (`TableFormat::Iceberg`), while native row decoding targets Parquet files and Delta table logs.
- **Write APIs:** **Out of scope** (OpenSharing / Delta Sharing v2 is a read-only sharing protocol).
