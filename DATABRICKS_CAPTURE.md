# Live Databricks Capture Plan — `opensharing-rs` (Milestone 2)

Target spend: **< $3** (keep total live session under 5 minutes using Serverless SQL only).

## Pre-Flight Status (Already Built & Verified Offline)
- `opensharing-client` now includes real zero-copy `object_store` cloud backends (`awsTempCredentials`, `r2Credentials`, `azureUserDelegationSas`, `gcpOauthToken`) via `cloud_storage.rs`.
- `opensharing-proto` tolerates Databricks wire variants (`ModelVersion.version` as string or int, RFC3339 or epoch-ms `expirationTime`, unknown NDJSON actions).
- `opensharing capture` records every asset endpoint in a fault-tolerant single pass, runs `opensharing-proto` schema checks immediately, and auto-scrubs `Bearer`, `dapi*`, `AKIA*`/`ASIA*`, SAS/S3 signatures, and `*.databricks.*` hostnames.

## Zero-Waste Execution Checklist
1. **Use Serverless SQL Warehouse Only:** Do **not** start an all-purpose Spark cluster.
2. **Create Minimal Fixtures (`< 30s`):** Run [scripts/databricks/01_setup.sql](scripts/databricks/01_setup.sql) in the Databricks SQL Editor, upload `examples/volumes/eval_corpus/prompts.jsonl` into `opensharing_demo.core.eval_corpus`, and download the `.share` file from the `DESCRIBE RECIPIENT` activation URL.
3. **Optional Preview Assets:** If Agent Skill Sharing / Model Sharing previews are enabled on the workspace, register `examples/skills/hello-skill/` and `tiny-reranker` v1 into `agent_hub`.
4. **One-Shot Capture + Smoke Check (`< 15s`):**
   ```bash
   ./scripts/databricks/02_run_capture.sh /tmp/databricks.share
   ```
   (Plus optionally test `opensharing pull` / `opensharing mount` / `opensharing eval-fetch` against your live share to verify end-to-end cloud `object_store` zero-copy downloads.)
5. **Immediate Teardown (`< 10s`):** Run [scripts/databricks/03_teardown.sql](scripts/databricks/03_teardown.sql) so ongoing spend drops to **$0**, then delete `/tmp/databricks.share`.
