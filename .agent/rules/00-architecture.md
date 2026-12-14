---
trigger: always_on
---
# Architecture Rules for opensharing-rs

- Follow the official Linux Foundation OpenSharing v2 specification (`OpenSharing-IO/OpenSharing`) strictly for URL paths, camelCase JSON field names, pagination (`maxResults`, `pageToken`, `nextPageToken`), and HTTP status codes.
- Keep storage provider-agnostic via `object_store` (local filesystem, S3, Cloudflare R2, MinIO).
- Temporary credentials must be strictly scoped to the asset's `storageLocation` prefix and never leak sibling shares or assets.
- Zero external cloud credentials required for `cargo test --workspace`.
