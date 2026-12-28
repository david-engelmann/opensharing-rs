<p align="center">
  <a href="https://opensharing.localhouse.dev/">
    <img src="https://raw.githubusercontent.com/david-engelmann/opensharing-rs/main/assets/hero.png" alt="opensharing-rs — Zero-Copy OpenSharing v2 & Delta Sharing in Rust" width="100%" />
  </a>
</p>

<p align="center">
  <strong>A native Rust server, async Apache Arrow client crate, and CLI for the Linux Foundation OpenSharing v2 &amp; Delta Sharing protocols.</strong><br/>
  Zero-copy sharing of <code>Table</code>, <code>Volume</code>, <code>Model</code>, and governed <code>AgentSkill</code> assets — no JVM or Python runtime required.
</p>

<p align="center">
  <a href="https://crates.io/crates/opensharing-cli"><img src="https://img.shields.io/crates/v/opensharing-cli.svg?style=flat-square&amp;color=F97316" alt="crates.io" /></a>
  <a href="https://docs.rs/opensharing-client"><img src="https://img.shields.io/docsrs/opensharing-client?style=flat-square&amp;color=22D3EE" alt="docs.rs" /></a>
  <a href="https://github.com/david-engelmann/opensharing-rs/actions/workflows/ci.yml"><img src="https://img.shields.io/github/actions/workflow/status/david-engelmann/opensharing-rs/ci.yml?branch=main&amp;style=flat-square&amp;label=CI" alt="CI" /></a>
  <a href="https://ghcr.io/david-engelmann/opensharing-rs"><img src="https://img.shields.io/badge/GHCR-v0.4.0-0EA5E9?style=flat-square&amp;logo=docker&amp;logoColor=white" alt="GHCR v0.4.0" /></a>
  <a href="Cargo.toml"><img src="https://img.shields.io/badge/MSRV-1.88%2B-orange?style=flat-square" alt="MSRV 1.88+" /></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-MIT-34D399?style=flat-square" alt="MIT License" /></a>
</p>

<p align="center">
  <a href="https://opensharing.localhouse.dev/"><strong>Interactive Demo</strong></a> &nbsp;·&nbsp;
  <a href="#quickstart"><strong>Quickstart</strong></a> &nbsp;·&nbsp;
  <a href="#architecture"><strong>Architecture</strong></a> &nbsp;·&nbsp;
  <a href="https://docs.rs/opensharing-client"><strong>API Docs</strong></a> &nbsp;·&nbsp;
  <a href="COMPATIBILITY.md"><strong>Compatibility</strong></a> &nbsp;·&nbsp;
  <a href="https://localhouse.dev"><strong>localhouse.dev</strong></a> &nbsp;·&nbsp;
  <a href="https://github.com/david-engelmann/opensharing-rs/releases/latest"><strong>Releases</strong></a>
</p>

<p align="center">
  <img src="https://raw.githubusercontent.com/david-engelmann/opensharing-rs/main/assets/demo-terminal.svg" alt="opensharing CLI live output: Delta query table, governed AgentSkill mount with SHA-256 lockfile, and full provider verification" width="100%" />
</p>

> **Disclaimer:** Not affiliated with or endorsed by Databricks. Databricks product names and endpoints are referenced solely to describe protocol compatibility.

---

## Why `opensharing-rs`?

<table>
  <tr>
    <td width="50%" valign="top">
      <strong>Zero-Copy Apache Arrow 60</strong><br/>
      Concurrent multi-file reads directly into Arrow <code>RecordBatch</code>es with column projection, typed partitions, internal row-tracking column stripping, and Parquet export — no JVM or Python overhead.
    </td>
    <td width="50%" valign="top">
      <strong>Modern Delta Table Support</strong><br/>
      Negotiates <code>responseformat=delta</code> with inline Z85 and external CRC32 Roaring64 <strong>Deletion Vectors</strong>, <strong>Column Mapping</strong> (<code>name</code> &amp; <code>id</code> + nested structs), time-travel snapshots, and decoded <strong>Change Data Feed</strong>.
    </td>
  </tr>
  <tr>
    <td width="50%" valign="top">
      <strong>Self-Hosted Native <code>_delta_log</code> Server</strong><br/>
      <code>opensharing-server</code> replays <code>_delta_log/*.json</code> commits directly with zero boilerplate config, hashed bearer ACLs, env-var secrets, SigV4 presigned URLs, HTTP <code>Range</code> (<code>206</code>), <code>/healthz</code>, and Prometheus <code>/metrics</code>.
    </td>
    <td width="50%" valign="top">
      <strong>Governed AgentSkills &amp; Secret Safety</strong><br/>
      Validates <code>SKILL.md</code> YAML frontmatter, mounts bundles atomically, pins SHA-256 digests in <code>opensharing.lock</code>, and ships a built-in VCR secret scrubber redacting tokens, JWTs, signed URLs, R2 IDs, and workspace hosts.
    </td>
  </tr>
</table>

---

## Architecture

<p align="center">
  <img src="https://raw.githubusercontent.com/david-engelmann/opensharing-rs/main/assets/architecture.svg" alt="opensharing-rs control plane and zero-copy object_store data plane architecture" width="100%" />
</p>

---

## Quickstart

### 1. Install

```bash
# Fast SHA-256 verified prebuilt binary (Linux x86_64/aarch64, macOS x86_64/arm64)
curl -fsSL https://get.localhouse.dev/opensharing | sh

# Or CLI from crates.io (Rust 1.88+)
cargo install opensharing-cli

# Or add the async Rust client & protocol crates
cargo add opensharing-client opensharing-proto

# Or run the server container directly from GHCR
docker run --rm -p 8088:8088 ghcr.io/david-engelmann/opensharing-rs:0.4.0
```

Prebuilt tarballs with `.sha256` checksums for Linux (`x86_64`, `aarch64`) and macOS (`x86_64`, `aarch64`) are published on **[GitHub Releases](https://github.com/david-engelmann/opensharing-rs/releases/latest)**.

### 2. Start a Server & Explore Assets

```bash
# Scaffold a local workspace (shares.toml, 0600 recipient.share, and data/)
opensharing init --dir ./my-share --share agent_hub

# Or serve the built-in offline fixture share
opensharing serve --config examples/shares.toml --bind 127.0.0.1:8088

# Production multi-cloud config (S3, R2, MinIO, Azure ADLS, GCP GCS via env vars)
opensharing serve --config examples/shares.cloud.toml --bind 0.0.0.0:8088
```

### 3. Query Tables, Stream CDF & Mount AgentSkills

```bash
# Discover shares and provider capabilities
opensharing ls --profile examples/sample.share agent_hub.core

# Query rows (--output json | jsonl | table | csv, --columns, --predicate-hints, --out-parquet)
opensharing query --profile examples/sample.share agent_hub.core.benchmark_scores --output table
opensharing query --profile examples/sample.share agent_hub.core.benchmark_scores --out-parquet ./scores.parquet

# Stream and decode Change Data Feed rows
opensharing changes --profile examples/sample.share agent_hub.core.benchmark_scores --starting-version 0 --decode

# Mount a governed AgentSkill with SHA-256 lockfile verification
opensharing mount --profile examples/sample.share agent_hub.core.hello-skill \
  --target ./.claude/skills/ --lock opensharing.lock

# Verify both mounted lockfile integrity and live server compatibility
opensharing verify --profile examples/sample.share --lock opensharing.lock
```

### 4. Zero-Copy Arrow in Rust

```rust,no_run
use opensharing_client::{OpenSharingClient, ResponseFormatMode, TableReadOptions};
use opensharing_proto::TableQueryRequest;
use std::path::Path;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let client = OpenSharingClient::from_profile_path(Path::new("examples/sample.share"))?;
    let result = client
        .read_table_batches(
            "agent_hub",
            "core",
            "benchmark_scores",
            &TableQueryRequest::default(),
            ResponseFormatMode::Delta,
            &TableReadOptions {
                concurrency: 8,
                columns: Some(vec!["model".into(), "score".into()]),
                ..Default::default()
            },
        )
        .await?;
    println!("Loaded {} Arrow RecordBatches (v{:?})", result.batches.len(), result.version);
    Ok(())
}
```

---

## Workspace Crates

| Crate | Version | Docs | Responsibility |
|---|---|---|---|
| [`opensharing-proto`](crates/opensharing-proto/src/lib.rs) | [![crates.io](https://img.shields.io/crates/v/opensharing-proto.svg?style=flat-square&color=F97316)](https://crates.io/crates/opensharing-proto) | [![docs.rs](https://img.shields.io/docsrs/opensharing-proto?style=flat-square&color=22D3EE)](https://docs.rs/opensharing-proto) | OpenSharing v2 & Delta Sharing Serde models, validation, `.share` loader, `opensharing.lock`, and VCR secret scrubber |
| [`opensharing-server`](crates/opensharing-server/src/lib.rs) | [![crates.io](https://img.shields.io/crates/v/opensharing-server.svg?style=flat-square&color=F97316)](https://crates.io/crates/opensharing-server) | [![docs.rs](https://img.shields.io/docsrs/opensharing-server?style=flat-square&color=22D3EE)](https://docs.rs/opensharing-server) | Axum server with `shares.toml` ACLs, native `_delta_log` reader, HMAC tokens, `object_store 0.14`, `/healthz`, and `/metrics` |
| [`opensharing-client`](crates/opensharing-client/src/lib.rs) | [![crates.io](https://img.shields.io/crates/v/opensharing-client.svg?style=flat-square&color=F97316)](https://crates.io/crates/opensharing-client) | [![docs.rs](https://img.shields.io/docsrs/opensharing-client?style=flat-square&color=22D3EE)](https://docs.rs/opensharing-client) | Async client with concurrent Arrow 60 & CDF decoding, Deletion Vectors, Column Mapping, and governed skill mounting |
| [`opensharing-cli`](crates/opensharing-cli/src/main.rs) | [![crates.io](https://img.shields.io/crates/v/opensharing-cli.svg?style=flat-square&color=F97316)](https://crates.io/crates/opensharing-cli) | [![CLI binary](https://img.shields.io/badge/docs-CLI%20reference-22D3EE?style=flat-square)](#quickstart) | `opensharing` binary (`init`, `serve`, `ls`, `inspect`, `query`, `changes`, `pull`, `mount`, `verify`, `capture`, `eval-fetch`) |

All four crates are published automatically from GitHub Actions via **`crates.io` OIDC Trusted Publishing (`trustpub_only: true`)**.

---

## Measured Compatibility

Full live & offline evidence is tracked in **[COMPATIBILITY.md](COMPATIBILITY.md)**.

| Feature / Target | Client | Server | Status / Notes |
|---|---|---|---|
| Shares, Schemas, Tables, Volumes & pagination | Yes | Yes | Handles Databricks `{}` empty list responses |
| Parquet & `responseformat=delta` table reads | Yes | Yes | HTTP `Range` (`206`) + SigV4 presigned URLs |
| Deletion Vectors (inline Z85 & external CRC32) + Column Mapping (`name`/`id`) | Yes | `_delta_log` | Verified live against Databricks `dv_cm_table` |
| Change Data Feed (`GET .../changes`) & timestamp snapshots | Yes | Yes | Verified live & with Python `delta-sharing` |
| `jsonPredicateHints` partition pruning | Pass-through | Yes | Hive `k=v/` & `_delta_log` `partitionValues` |
| Cloud `object_store 0.14` (S3, R2, MinIO, ADLS, GCS, Local FS) | Yes | Yes | Automatic `501 → url` fallback in client `pull` |
| Python `delta-sharing` client interoperability | N/A | Yes | Verified via `./scripts/verify_python_client.sh` |
| `Models` & governed `AgentSkills` (`.lock` verification) | Yes | Yes | Databricks open-recipient `404` reported as capability |

---

<details>
<summary><strong>Known Limitations</strong></summary>

- **Databricks UC `catalogManaged` + `v2Checkpoint` tables:** Databricks OpenSharing rejects external open-recipient queries on tables retaining those features (`400 DS_UNSUPPORTED_DELTA_TABLE_FEATURES`). Dropping them while keeping `deletionVectors` and `columnMapping` enabled allows live `responseformat=delta` reads.
- **Open-recipient AI Assets on Databricks:** `models` and `skills` return `404 ENDPOINT_NOT_FOUND` on open recipients; `opensharing ls` reports `capabilities: { models: false, skills: false }` instead of erroring.
- **R2 Temporary Table Credentials:** Databricks returns `501 DS_UNSUPPORTED_OPERATION: R2TempCredentials`; `opensharing pull` automatically falls back to pre-signed URLs (`accessMode: "url"`).
- **Live Cloud Credentials & Iceberg Rows:** AWS S3, Azure ADLS, and GCS credential stores are verified via offline tests (live capture ran on Cloudflare R2); native row decoding targets Delta/Parquet files.

</details>

<details>
<summary><strong>CLI Exit Codes</strong></summary>

| Exit Code | Meaning |
|---|---|
| `0` | Success |
| `1` | Runtime, authentication, OpenSharing/Databricks API error, or SHA-256 lockfile verification failure |
| `2` | Invalid CLI arguments or usage error |

</details>

<details>
<summary><strong>Recording New Live Conformance Fixtures Safely</strong></summary>

See [DATABRICKS_CAPTURE.md](DATABRICKS_CAPTURE.md) and [SECURITY.md](SECURITY.md):

1. Provision disposable fixtures with `scripts/databricks/01_setup.sql` on a Serverless SQL Warehouse.
2. Save the one-time `.share` profile outside the repo with `chmod 600 /tmp/databricks.share`.
3. Run `./scripts/databricks/02_run_capture.sh /tmp/databricks.share` (scrubs secrets, runs `./scripts/check_secrets.sh`, validates conformance).
4. Immediately execute `scripts/databricks/03_teardown.sql`, delete `/tmp/databricks.share`, and reset metastore sharing scope to `INTERNAL`.

</details>

<details>
<summary><strong>Local Verification Commands</strong></summary>

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --offline -- -D warnings
cargo test --workspace --offline
RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps --offline
cargo deny check
./scripts/verify_python_client.sh
./scripts/check_secrets.sh
```

</details>

---

## Part of [localhouse.dev](https://localhouse.dev)

*LocalStack for the Modern Lakehouse* — offline-first Rust tools for testing Databricks, Delta Lake, and Iceberg pipelines in CI with zero cloud credentials:

- [`zerobus-local`](https://zerobus.localhouse.dev) ([GitHub](https://github.com/david-engelmann/zerobus-local)) — Wire-compatible Databricks Zerobus Ingest daemon landing ACID Delta Lake tables.
- [`pipesql-rs`](https://pipesql.localhouse.dev) ([GitHub](https://github.com/david-engelmann/pipesql-rs)) — Databricks SQL &amp; GoogleSQL Pipe Syntax (`|>`) compiler, formatter, DataFusion runner &amp; live WASM playground.
- [`icegauge`](https://icegauge.localhouse.dev) ([GitHub](https://github.com/david-engelmann/icegauge)) — Multi-engine Apache Iceberg REST conformance suite and token-scrubbing VCR replay proxy.
- [`lakewatch-local`](https://lakewatch.localhouse.dev) ([GitHub](https://github.com/david-engelmann/lakewatch-local)) — Offline Detection-as-Code runtime, Sigma compiler, and MITRE ATT&amp;CK/ATLAS analyzer.

---

<p align="center">
  <a href="CHANGELOG.md">Changelog</a> ·
  <a href="ROADMAP.md">Roadmap</a> ·
  <a href="CONTRIBUTING.md">Contributing</a> ·
  <a href="CODE_OF_CONDUCT.md">Code of Conduct</a> ·
  <a href="SECURITY.md">Security</a> ·
  <a href="LICENSE">MIT License</a>
</p>
