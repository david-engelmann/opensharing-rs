# Security Policy

## Reporting a Vulnerability

If you discover a security vulnerability in `opensharing-rs` (including path traversal, credential scope bypass, lockfile verification bypass, or secret-scrubber gaps), please **do not** open a public GitHub issue with exploit details.

Instead, report it privately to the repository maintainers via GitHub Security Advisories ("Report a vulnerability" in the repository Security tab) or direct private contact with maintainers. Include:
- Affected crate and version (or commit hash)
- Minimal reproduction steps or scrubbed payload
- Potential impact on confidentiality, integrity, or credential scoping

## Built-in Secret Scrubber (`opensharing-proto::vcr`)

To prevent accidental leaks in VCR conformance cassettes and diagnostic reports, `opensharing capture` (and `vcr::scrub_text` / `vcr::scrub_cassette`) automatically redacts:
- `Authorization: Bearer ...` headers and bare `dapi...` Databricks tokens (`REDACTED_BEARER_TOKEN`)
- `AWS`, `Azure SAS`, `GCP OAuth`, and `R2` credential structs (`awsTempCredentials`, `r2Credentials`, `azureUserDelegationSas`, `gcpOauthToken`)
- Signed URL query parameters (`X-Amz-Signature`, `X-Amz-Credential`, `X-Amz-Security-Token`, `sig`, `token`, etc.) without breaking surrounding JSON/NDJSON delimiters
- JWT tokens (`eyJ...`) and email addresses
- Cloudflare R2 32-hex account IDs (`<32-hex>.r2.cloudflarestorage.com` -> `REDACTED_R2_ACCOUNT.r2.cloudflarestorage.com`)
- Databricks workspace hostnames (`*.cloud.databricks.com`, `*.azuredatabricks.net`, `*.gcp.databricks.com` -> `REDACTED_HOST`)

Both `scripts/check_secrets.sh` and `cargo test -p opensharing-cli --test conformance` verify committed fixtures, cassettes, and reports against these patterns in CI.
