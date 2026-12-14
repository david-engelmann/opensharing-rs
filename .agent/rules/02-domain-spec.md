---
trigger: model_decision
description: Apply when implementing OpenSharing v2 endpoints, AgentSkill objects, Models, Volumes, or credential vending
---
# OpenSharing v2 Protocol Reference (OpenSharing-IO/OpenSharing)

- **Four Specified Asset Types:**
  1. **Tables:** Delta Lake, Apache Iceberg, and Parquet metadata + `ndjson` file actions.
  2. **Volumes:** List/Get volumes + `GenerateTemporaryVolumeCredentials`.
  3. **Agent Skills (`agentskills.io` `SKILL.md` directories):**
     - Required fields: `name` (lowercase alphanumeric + hyphens, max 64 chars), `schema`, `share`, `description` (max 1024 chars), `storageLocation`.
     - Optional fields: `shareId`, `id`, `license`, `compatibility` (max 500 chars), `allowedTools`, `metadata`.
     - Endpoints (case-insensitive `{share}`, `{schema}`, `{skill}`):
       - `GET {prefix}/shares/{share}/schemas/{schema}/skills`
       - `GET {prefix}/shares/{share}/schemas/{schema}/skills/{skill}`
       - `POST {prefix}/shares/{share}/schemas/{schema}/skills/{skill}/temporary-skill-credentials`
  4. **ML Models:** `Model` + `ModelVersion` lifecycle status + `POST .../models/{model}/versions/{version}/temporary-model-credentials`.
- **Profile file (`.share`):** `shareCredentialsVersion`, `endpoint`, `bearerToken`, optional `expirationTime`.
