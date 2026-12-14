#!/usr/bin/env bash
set -euo pipefail

# Verify no secrets, tokens, keys, JWTs, signed URL signatures, R2 account IDs,
# or Databricks workspace hostnames appear in committed fixtures, cassettes, or reports.

TARGETS=()
if [[ $# -gt 0 ]]; then
  TARGETS=("$@")
else
  for dir in tests/conformance/fixtures tests/conformance/databricks_live; do
    if [[ -d "$dir" ]]; then
      while IFS= read -r -d '' f; do
        TARGETS+=("$f")
      done < <(find "$dir" -type f -print0)
    fi
  done
  if [[ -f ".agent/LAUNCH_REPORT.md" ]]; then
    TARGETS+=(".agent/LAUNCH_REPORT.md")
  fi
fi

if [[ ${#TARGETS[@]} -eq 0 ]]; then
  echo "No targets found to scan."
  exit 0
fi

PATTERN='(dapi[A-Za-z0-9_-]{8,}|(AKIA|ASIA)[0-9A-Z]{12,}|eyJ[A-Za-z0-9_-]{10,}\.eyJ[A-Za-z0-9_-]{10,}|azuredatabricks\.net|cloud\.databricks\.com|gcp\.databricks\.com|X-Amz-Signature=[0-9a-fA-F]{16,}|[0-9a-f]{32}\.r2\.cloudflarestorage\.com)'

FAILED=0
for target in "${TARGETS[@]}"; do
  if grep -E -n "$PATTERN" "$target"; then
    echo "ERROR: Potential secret or unredacted host detected in $target!" >&2
    FAILED=1
  fi
done

if [[ $FAILED -ne 0 ]]; then
  exit 2
fi

echo "Secret-leak check passed (${#TARGETS[@]} file(s) scanned)."
