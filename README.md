# opensharing-rs

[![CI](https://github.com/david-engelmann/opensharing-rs/actions/workflows/ci.yml/badge.svg)](https://github.com/david-engelmann/opensharing-rs/actions/workflows/ci.yml)
[![crates.io](https://img.shields.io/crates/v/opensharing-cli.svg)](https://crates.io/crates/opensharing-cli)
[![docs.rs](https://docs.rs/opensharing-client/badge.svg)](https://docs.rs/opensharing-client)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)
[![MSRV: 1.88+](https://img.shields.io/badge/MSRV-1.88%2B-orange.svg)](Cargo.toml)
[![Protocol: OpenSharing v2](https://img.shields.io/badge/protocol-OpenSharing%20v2-teal.svg)](COMPATIBILITY.md)

`opensharing-rs` is a native Rust server, async client crate, and CLI implementing the Linux Foundation **OpenSharing v2** and **Delta Sharing** protocols for zero-copy, credential-vended sharing of `Table`, `Volume`, `Model`, and governed `AgentSkill` assets. It is built for Rust data engineering teams, AI agent runtimes, and lakehouse operators who need fast, dependency-light table queries (including Delta Deletion Vectors and Column Mapping), audited benchmark fetches, or a self-hosted `object_store`-backed sharing server without JVM or Python overhead.

> **Disclaimer:** Not affiliated with or endorsed by Databricks. Databricks product names and endpoints are referenced solely to describe protocol compatibility.

```mermaid
flowchart LR
  CLI["opensharing CLI / Client<br/>(Delta, DV, Column Mapping, Skill Mount)"]
  Py["Python delta-sharing / Spark"]
  Srv["opensharing-server (Axum)<br/>(shares.toml ACLs + HMAC + /healthz)"]
  Dbx["Databricks OpenSharing v2<br/>(*.opensharing.*.cloud.databricks.com)"]
  Store["object_store Storage<br/>(Local FS, AWS S3, Cloudflare R2, MinIO)"]

  CLI -->|".share + delta-sharing-capabilities"| Srv
  CLI -->|".share + delta-sharing-capabilities"| Dbx
  Py -->|"HTTP Parquet / CDF / Range"| Srv
  Srv -->|"SigV4 presigned URLs or HMAC tokens"| Store
  Dbx -->|"Pre-signed R2/S3 URLs"| Store
  CLI -.->|"Zero-copy fetch"| Store
```

---

## Workspace Layout

- [`crates/opensharing-proto`](crates/opensharing-proto/src/lib.rs): OpenSharing v2 & Delta Sharing Serde models, strict validation, `.share` profile loader, pagination, `opensharing.lock` SHA-256 integrity helpers, Databricks error envelopes, and the VCR secret scrubber.
- [`crates/opensharing-server`](crates/opensharing-server/src/lib.rs): Self-hosted Axum server backed by `shares.toml` ACLs (inline or `*_env` secrets), hashed bearer tokens, native `_delta_log/*.json` reader, HMAC-SHA256 scoped storage endpoints with HTTP `Range` support, `object_store` (local FS, S3, Cloudflare R2, MinIO, Azure ADLS, GCP GCS), history timestamps, CDF (`GET .../changes`), `jsonPredicateHints` pruning, and Prometheus `GET /metrics`.
- [`crates/opensharing-client`](crates/opensharing-client/src/lib.rs): Async Rust client with `.share` profile loading, auto-pagination, credential caching, concurrent Arrow `RecordBatch` & CDF reader (`delta_reader` supporting Roaring64 DVs, Column Mapping `name`/`id`, typed partitions, and Parquet export), capability discovery, automatic `501 -> url` fallback, governed `AgentSkill` mounting, and audited `eval-fetch`.
- [`crates/opensharing-cli`](crates/opensharing-cli/src/main.rs): `opensharing` binary (`init`, `serve`, `ls`, `inspect`, `query`, `changes`, `pull`, `mount`, `verify`, `capture`, `eval-fetch`) with `OPENSHARING_PROFILE` support, CSV/Parquet export, and decoded CDF output.

---

## Install & Quickstart (Offline Local Mode)

### Install

```bash
# Install the CLI from crates.io (requires Rust 1.88+ via rustup)
cargo install opensharing-cli

# Or add the Rust client / protocol crates to your project
cargo add opensharing-client opensharing-proto
```

- **Prebuilt binaries:** Download tarballs and `.sha256` checksums for Linux (`x86_64`, `aarch64`) and macOS (`x86_64`, `aarch64`) from [GitHub Releases](https://github.com/david-engelmann/opensharing-rs/releases/latest).
- **Container image:** Pull `ghcr.io/david-engelmann/opensharing-rs:latest` (published on tag releases) or build locally:
  ```bash
  docker build -t opensharing .
  docker run --rm -p 8088:8088 opensharing
  ```
- **From source:**
  ```bash
  cargo build --release --bin opensharing
  # or install into ~/.cargo/bin:
  cargo install --path crates/opensharing-cli --locked
  ```

### 1. Start the OpenSharing v2 Server

```bash
# Quickstart: scaffold a local workspace (`shares.toml`, `0600` `recipient.share`, `data/`)
opensharing init --dir ./my-share --share agent_hub

# Or run the built-in offline local fixtures
cargo run -p opensharing-cli -- serve --config examples/shares.toml --bind 127.0.0.1:8088

# Production cloud backends (AWS S3, Cloudflare R2, MinIO, Azure, GCS via env vars)
cargo run -p opensharing-cli -- serve --config examples/shares.cloud.toml --bind 0.0.0.0:8088

# Unauthenticated readiness/liveness & Prometheus metrics probes
curl -fsS http://127.0.0.1:8088/healthz
curl -fsS http://127.0.0.1:8088/metrics
```

### 2. List Assets, Query Table Rows, and Inspect Change Data Feed

```bash
# List accessible shares
cargo run -p opensharing-cli -- ls --profile examples/sample.share

# List assets & discovered capabilities in agent_hub.core
cargo run -p opensharing-cli -- ls --profile examples/sample.share agent_hub.core

# Query and decode Delta / Parquet rows (supports --columns, --predicate-hints, --out-parquet, --output json|jsonl|table|csv)
cargo run -p opensharing-cli -- query --profile examples/sample.share agent_hub.core.benchmark_scores
cargo run -p opensharing-cli -- query --profile examples/sample.share agent_hub.core.benchmark_scores --output table
cargo run -p opensharing-cli -- query --profile examples/sample.share agent_hub.core.benchmark_scores --columns model,score --output csv

# Query Change Data Feed starting at version 0 (add --decode to stream decoded rows)
cargo run -p opensharing-cli -- changes --profile examples/sample.share agent_hub.core.benchmark_scores --starting-version 0
```

Sample `opensharing query` output:

```json
{
  "accessMode": "url",
  "fileCount": 1,
  "responseFormat": "delta",
  "rowCount": 3,
  "rows": [
    {
      "model": "opensharing-eval-small",
      "score": 0.87
    },
    {
      "model": "opensharing-eval-medium",
      "score": 0.92
    },
    {
      "model": "opensharing-eval-large",
      "score": 0.96
    }
  ],
  "version": 1
}
```

### 3. Mount a Governed `AgentSkill` & Verify Integrity

```bash
# Mount hello-skill with SKILL.md frontmatter + SHA-256 lockfile verification
cargo run -p opensharing-cli -- mount \
  --profile examples/sample.share \
  agent_hub.core.hello-skill \
  --target ./.claude/skills/ \
  --lock opensharing.lock

# Verify mounted skills offline (and optionally verify a live server profile with --profile)
cargo run -p opensharing-cli -- verify --lock opensharing.lock
```

### 4. Pull Assets & Audited `eval-fetch`

```bash
# Pull an ML model checkpoint or table into ./downloaded/
cargo run -p opensharing-cli -- pull --profile examples/sample.share agent_hub.core.tiny-reranker --out ./downloaded/

# Stream evaluation data in memory (zero persistent cache) and append JSONL audit log
cargo run -p opensharing-cli -- eval-fetch \
  --profile examples/sample.share \
  agent_hub.core.benchmark_scores \
  --audit-log eval_audit.jsonl
```

### 5. Async Rust Client Example

```rust,no_run
use opensharing_client::{OpenSharingClient, ResponseFormatMode};
use opensharing_proto::TableQueryRequest;
use std::path::Path;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let client = OpenSharingClient::from_profile_path(Path::new("examples/sample.share"))?;
    let result = client
        .read_table_rows(
            "agent_hub",
            "core",
            "benchmark_scores",
            &TableQueryRequest::default(),
            ResponseFormatMode::Delta,
        )
        .await?;
    println!("Read {} rows (version {:?})", result.rows.len(), result.version);
    Ok(())
}
```

---

## Feature & Compatibility Matrix

See [COMPATIBILITY.md](COMPATIBILITY.md) for the full measured report. Summary:

| Feature / Target | Client (`opensharing-client`) | Server (`opensharing-server`) | Status / Notes |
|---|---|---|---|
| Shares, Schemas, Tables, Volumes listing & pagination | Yes | Yes | Handles Databricks `{}` empty lists |
| Parquet & Delta `responseformat=delta` table reads | Yes | Yes | HTTP `Range` + presigned URLs |
| Deletion Vectors (inline Z85 & external CRC32) + Column Mapping (`name`/`id`) | Yes | N/A | Verified live against Databricks `dv_cm_table` |
| Change Data Feed (`GET .../changes`) & timestamp snapshots | Yes | Yes | Verified live & with Python `delta-sharing` |
| `jsonPredicateHints` partition pruning | Pass-through | Yes | Hive `k=v/` partition segment filtering |
| Cloud `object_store` (`s3`, `s3a`, `r2`, `gs`, `abfs`, `abfss`) | Yes | S3 / R2 / MinIO + Local | Automatic `501 -> url` fallback in client `pull` |
| Python `delta-sharing` client interoperability | N/A | Yes | Verified via `./scripts/verify_python_client.sh` |
| `Models` & governed `AgentSkills` (`.lock` verification) | Yes | Yes | Open-recipient Databricks returns `404` (`capabilities.models/skills = false`) |

---

## Known Limitations

- **Databricks Unity Catalog `catalogManaged` + `v2Checkpoint` tables:** Databricks OpenSharing itself rejects external open-recipient queries on tables that retain `catalogManaged` and `v2Checkpoint` features (`400 DS_UNSUPPORTED_DELTA_TABLE_FEATURES`), even when advertised in `delta-sharing-capabilities`. Dropping `catalogManaged` and `v2Checkpoint` while keeping `deletionVectors` and `columnMapping` enabled allows `opensharing query --format delta` to read them live.
- **Open-recipient AI Assets on Databricks:** Databricks currently returns `404 ENDPOINT_NOT_FOUND` for `models` and `skills` on open recipients. `opensharing ls` reports these as `capabilities: { models: false, skills: false }` rather than failing.
- **R2 Temporary Table Credentials:** Databricks returns `501 DS_UNSUPPORTED_OPERATION: R2TempCredentials` when requesting `temporary-table-credentials`; `opensharing pull` automatically falls back to pre-signed URLs (`accessMode: "url"`).
- **AWS / Azure / GCP Live Credentials & Iceberg Rows:** S3, Azure ADLS, and GCS credential stores are verified via offline unit tests only; native row decoding targets Delta/Parquet files (not Iceberg manifests).

---

## CLI Exit Codes

| Exit Code | Meaning |
|---|---|
| `0` | Success |
| `1` | Runtime, authentication, OpenSharing/Databricks API error, or SHA-256 lockfile verification failure |
| `2` | Invalid CLI arguments or usage error |

---

## Recording New Live Conformance Fixtures Safely

See [DATABRICKS_CAPTURE.md](DATABRICKS_CAPTURE.md) and [SECURITY.md](SECURITY.md) for the full runbook:

1. Provision disposable fixtures using `scripts/databricks/01_setup.sql` on a Serverless SQL Warehouse.
2. Save the one-time `.share` profile **outside** the repository with `chmod 600 /tmp/databricks.share`.
3. Capture and validate without leaking secrets:
   ```bash
   ./scripts/databricks/02_run_capture.sh /tmp/databricks.share
   ```
   This runs `opensharing capture` (scrubbing bearer tokens, `dapi*`, JWTs, AWS/R2 keys, R2 account IDs, emails, signed URL signatures, and Databricks workspace hostnames), scans the output with `./scripts/check_secrets.sh`, and runs `cargo test -p opensharing-cli --test conformance`.
4. Immediately run `scripts/databricks/03_teardown.sql`, delete `/tmp/databricks.share`, and reset metastore sharing scope to `INTERNAL` if modified.

---

## Verification

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --offline -- -D warnings
cargo test --workspace --offline
RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps --offline
./scripts/verify_python_client.sh
./scripts/check_secrets.sh
```

See [CHANGELOG.md](CHANGELOG.md), [CONTRIBUTING.md](CONTRIBUTING.md), [SECURITY.md](SECURITY.md), and [LICENSE](LICENSE).
