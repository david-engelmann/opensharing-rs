#!/usr/bin/env bash
set -euo pipefail

if [[ $# -lt 1 ]]; then
  echo "Usage: $0 <path-to-databricks.share> [share] [schema]" >&2
  exit 1
fi

PROFILE_PATH="$1"
SHARE_ARG="${2:-}"
SCHEMA_ARG="${3:-}"
OUT_FILE="tests/conformance/databricks_live/databricks_live.json"

export PATH="$HOME/.cargo/bin:$PATH"

echo "==> Building opensharing CLI..."
cargo build -p opensharing-cli --offline

BIN="./target/debug/opensharing"
mkdir -p "$(dirname "$OUT_FILE")"

CAPTURE_ARGS=(capture --profile "$PROFILE_PATH" --out "$OUT_FILE")
if [[ -n "$SHARE_ARG" ]]; then
  CAPTURE_ARGS+=(--share "$SHARE_ARG")
fi
if [[ -n "$SCHEMA_ARG" ]]; then
  CAPTURE_ARGS+=(--schema "$SCHEMA_ARG")
fi

echo "==> Capturing live Databricks OpenSharing responses -> $OUT_FILE"
"$BIN" "${CAPTURE_ARGS[@]}"

echo "==> Running secret-leak verification scan on $OUT_FILE..."
if ! ./scripts/check_secrets.sh "$OUT_FILE"; then
  echo "ERROR: Unredacted secret or workspace hostname detected in $OUT_FILE! Deleting output." >&2
  rm -f "$OUT_FILE"
  exit 2
fi

echo "==> Running conformance tests against captured fixture..."
cargo test -p opensharing-cli --test conformance --offline

echo "==> Done! Now run scripts/databricks/03_teardown.sql on your Databricks SQL Warehouse to stop storage/compute costs."
