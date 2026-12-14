---
trigger: model_decision
description: Apply when implementing OpenSharing protocol tests, credential vending tests, or Databricks VCR interop
---
# Testing & VCR Interop Rules

- Test every asset type (`Table`, `Volume`, `Model`/`ModelVersion`, `AgentSkill`) through a live in-process `opensharing-server` instance.
- Test negative security boundaries explicitly: 401 invalid bearer token, 403 unauthorized share, case-insensitive routing, path traversal in skill filenames, expired temporary credentials, and tampered `opensharing.lock` SHA-256 hashes.
- Scrub bearer tokens, STS keys, presigned URL signatures, and workspace hostnames in all VCR fixtures.
