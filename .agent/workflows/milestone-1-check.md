---
description: Audit Milestone 1 readiness before wrapping up opensharing-rs
---
Verify every Milestone 1 gate before producing the final Walkthrough artifact:

- [ ] opensharing-proto implements OpenSharing v2 schemas and strict validation for Share, Schema, Table, Volume, Model/ModelVersion, AgentSkill, and Global Distribution metadata
- [ ] opensharing-server serves all list/get/query/temporary-credentials endpoints with bearer-token recipient ACLs and strict storageLocation prefix confinement
- [ ] opensharing-client loads .share profiles, paginates cleanly, refreshes temporary credentials, and fetches all 4 asset types
- [ ] `opensharing mount` materializes versioned AgentSkills with SHA-256 opensharing.lock verification and path-traversal rejection
- [ ] `opensharing eval-fetch` emits structured JSONL audit logs without persistent unintended cache
- [ ] End-to-end offline integration tests pass for all 4 asset types and negative security paths

Run `/verify` and confirm zero warnings, zero skipped core tests, and zero network calls required for `cargo test --workspace`.
