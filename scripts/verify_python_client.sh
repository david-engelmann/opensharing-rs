#!/usr/bin/env bash
set -euo pipefail

# Verify opensharing-server compatibility against the reference open-source
# Python `delta-sharing` client (`list_shares`, `list_all_tables`, `load_as_pandas`,
# and `load_table_changes_as_pandas`).

VENV_DIR="${OPENS_PY_VENV:-/tmp/opensharing_py_venv}"
if [[ ! -x "$VENV_DIR/bin/python" ]]; then
  echo "Creating Python venv at $VENV_DIR with delta-sharing, pandas, pyarrow..."
  python3 -m venv "$VENV_DIR"
  "$VENV_DIR/bin/pip" install --quiet delta-sharing pandas pyarrow
fi

export PATH="$HOME/.cargo/bin:$PATH"
if [[ ! -x "./target/debug/opensharing" ]]; then
  cargo build -p opensharing-cli
fi

PORT="$("$VENV_DIR/bin/python" -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1",0)); print(s.getsockname()[1]); s.close()')"
TMP_DIR="$(mktemp -d)"
SHARE_FILE="$TMP_DIR/local.share"
SERVER_LOG="$TMP_DIR/server.log"

cat > "$SHARE_FILE" <<EOF
{
  "shareCredentialsVersion": 1,
  "endpoint": "http://127.0.0.1:${PORT}/api/2.0/sharing",
  "bearerToken": "dev-recipient-token-123",
  "expirationTime": "2030-01-01T00:00:00Z"
}
EOF
chmod 600 "$SHARE_FILE"

./target/debug/opensharing serve --config examples/shares.toml --bind "127.0.0.1:${PORT}" >"$SERVER_LOG" 2>&1 &
SERVER_PID=$!

cleanup() {
  kill "$SERVER_PID" >/dev/null 2>&1 || true
  wait "$SERVER_PID" >/dev/null 2>&1 || true
  rm -rf "$TMP_DIR"
}
trap cleanup EXIT

"$VENV_DIR/bin/python" - "$SHARE_FILE" "http://127.0.0.1:${PORT}/api/2.0/sharing" <<'PY'
import sys, time, urllib.request, delta_sharing

profile_path = sys.argv[1]
endpoint = sys.argv[2]

# Wait for server to bind
for _ in range(40):
    try:
        req = urllib.request.Request(
            f"{endpoint}/shares",
            headers={"Authorization": "Bearer dev-recipient-token-123"},
        )
        with urllib.request.urlopen(req, timeout=1) as resp:
            if resp.status == 200:
                break
    except Exception:
        time.sleep(0.15)
else:
    raise RuntimeError("opensharing-server did not become ready in time")

client = delta_sharing.SharingClient(profile_path)
shares = client.list_shares()
print("Shares:", [s.name for s in shares])
assert [s.name for s in shares] == ["agent_hub"], f"unexpected shares: {shares}"

tables = client.list_all_tables()
print("Tables:", [f"{t.share}.{t.schema}.{t.name}" for t in tables])
assert any(t.name == "benchmark_scores" for t in tables), f"missing benchmark_scores: {tables}"

df = delta_sharing.load_as_pandas(f"{profile_path}#agent_hub.core.benchmark_scores")
print("Snapshot rows:\n", df)
assert len(df) == 3, f"expected 3 rows, got {len(df)}"
assert list(df.columns) == ["model", "score"], f"unexpected columns: {list(df.columns)}"

cdf_df = delta_sharing.load_table_changes_as_pandas(
    f"{profile_path}#agent_hub.core.benchmark_scores",
    starting_version=0,
    ending_version=1,
)
print("CDF rows:\n", cdf_df)
assert len(cdf_df) == 3, f"expected 3 CDF rows, got {len(cdf_df)}"
print("Python delta-sharing interop check PASSED.")
PY
