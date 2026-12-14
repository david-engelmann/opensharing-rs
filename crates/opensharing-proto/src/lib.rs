//! OpenSharing v2 wire models, strict field validation, `.share` profile parser,
//! pagination envelopes, and lockfile integrity helpers.
//!
//! # Examples
//!
//! ```
//! use opensharing_proto::{parse_ndjson, validate_relative_path, vcr};
//!
//! let ndjson = "{\"protocol\":{\"minReaderVersion\":1}}\n\
//!               {\"metaData\":{\"id\":\"t1\",\"format\":{\"provider\":\"parquet\"},\"schemaString\":\"{}\",\"partitionColumns\":[]}}\n";
//! let resp = parse_ndjson(ndjson).unwrap();
//! assert_eq!(resp.protocol.min_reader_version, 1);
//!
//! assert!(validate_relative_path("scripts/run.sh").is_ok());
//! assert!(validate_relative_path("../secret").is_err());
//!
//! let clean = vcr::scrub_text("Authorization: Bearer dapi0123456789abcdef");
//! assert!(!clean.contains("dapi0123456789abcdef"));
//! ```

pub mod credentials;
pub mod distribution;
pub mod error;
pub mod lockfile;
pub mod models;
pub mod pagination;
pub mod path;
pub mod profile;
pub mod vcr;

pub use credentials::{
    AwsTempCredentials, AzureUserDelegationSas, GcpOauthToken, LocalScopedCredentials,
    R2Credentials, ScopedObjectEntry, ScopedObjectList, TemporaryCredentials,
    TemporaryCredentialsRequest,
};
pub use distribution::{DistributionReplica, GlobalDistribution};
pub use error::{ErrorInfoDetail, ProtocolErrorResponse, ValidationError};
pub use lockfile::{compute_bundle_sha256, LockedSkill, Lockfile};
pub use models::{
    parse_ndjson, parse_skill_frontmatter, serialize_ndjson, AgentSkill, AssetKind,
    DeletionVectorDescriptor, DeltaAddAction, DeltaCdfAction, DeltaMetadata, DeltaProtocol,
    DeltaRemoveAction, DeltaSharingCapabilities, DeltaSingleAction, EndStreamAction,
    GetShareResponse, Model, ModelVersion, ModelVersionStatus, NdjsonAction, ResolvedTableFile,
    Schema, Share, SkillFrontmatter, Table, TableChangeType, TableChangesRequest, TableFileAction,
    TableFormat, TableFormatSpec, TableMetadata, TableProtocol, TableQueryRequest,
    TableQueryResponse, Volume, DEFAULT_DELTA_CAPABILITIES, PARQUET_CAPABILITIES,
};
pub use pagination::{paginate, ListResponse, PageParams};
pub use path::{validate_relative_path, validate_storage_location};
pub use profile::ShareProfile;

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Utc;
    use std::collections::BTreeMap;

    fn sample_skill() -> AgentSkill {
        AgentSkill {
            name: "hello-skill".into(),
            schema: "core".into(),
            share: "agent_hub".into(),
            description: "Valid governed skill".into(),
            storage_location: "file://examples/skills/hello-skill/".into(),
            share_id: None,
            id: None,
            license: Some("MIT".into()),
            compatibility: Some("Any AgentSkills-compatible coding agent".into()),
            allowed_tools: Some("Read Grep".into()),
            metadata: BTreeMap::new(),
            global_distribution: None,
        }
    }

    #[test]
    fn validates_agent_skill_constraints() {
        let skill = sample_skill();
        assert!(skill.validate().is_ok());

        for bad_name in ["", "Bad_Name", "-leading", "trailing-", "double--hyphen"] {
            let bad = AgentSkill {
                name: bad_name.into(),
                ..skill.clone()
            };
            assert!(
                matches!(bad.validate(), Err(ValidationError::InvalidSkillName(_))),
                "expected InvalidSkillName for '{bad_name}'"
            );
        }

        let too_long_name = AgentSkill {
            name: "a".repeat(65),
            ..skill.clone()
        };
        assert!(matches!(
            too_long_name.validate(),
            Err(ValidationError::InvalidSkillName(_))
        ));

        let too_long_desc = AgentSkill {
            description: "x".repeat(1025),
            ..skill.clone()
        };
        assert!(matches!(
            too_long_desc.validate(),
            Err(ValidationError::DescriptionTooLong)
        ));

        let too_long_compat = AgentSkill {
            compatibility: Some("x".repeat(501)),
            ..skill
        };
        assert!(matches!(
            too_long_compat.validate(),
            Err(ValidationError::CompatibilityTooLong)
        ));
    }

    #[test]
    fn rejects_unsafe_relative_paths() {
        assert!(validate_relative_path("SKILL.md").is_ok());
        assert!(validate_relative_path("scripts/run.sh").is_ok());

        for bad in [
            "",
            "/etc/passwd",
            "../secret.txt",
            "scripts/../../secret.txt",
            "./SKILL.md",
            "a//b",
            "windows\\path.txt",
            "C:\\Users\\file.txt",
            "C:foo.txt",
            "bad\0file.txt",
        ] {
            assert!(
                matches!(
                    validate_relative_path(bad),
                    Err(ValidationError::UnsafeRelativePath(_, _))
                ),
                "expected rejection for '{bad}'"
            );
        }
    }

    #[test]
    fn validates_storage_locations() {
        assert!(validate_storage_location("file://examples/skills/hello-skill/").is_ok());
        assert!(validate_storage_location("file:///tmp/opensharing/").is_ok());
        assert!(validate_storage_location("s3://my-bucket/skills/hello/").is_ok());
        assert!(validate_storage_location("r2://my-bucket/models/v1/").is_ok());
        assert!(validate_storage_location("ftp://example.com/file").is_err());
        assert!(validate_storage_location("file://").is_err());
    }

    #[test]
    fn validates_share_profile_and_expiration() {
        let json = r#"{
          "shareCredentialsVersion": 1,
          "endpoint": "http://127.0.0.1:8088/api/2.0/sharing/",
          "bearerToken": "dev-token",
          "expirationTime": "2020-01-01T00:00:00Z"
        }"#;
        let profile = ShareProfile::from_json_str(json).expect("valid profile");
        assert_eq!(
            profile.normalized_endpoint(),
            "http://127.0.0.1:8088/api/2.0/sharing"
        );
        assert!(profile.is_expired(Utc::now()));
    }

    #[test]
    fn paginates_and_rejects_invalid_tokens() {
        let items = vec![1, 2, 3];
        let p1 = paginate(&items, Some(2), None).expect("page 1");
        assert_eq!(p1.items, vec![1, 2]);
        assert_eq!(p1.next_page_token.as_deref(), Some("2"));

        let p2 = paginate(&items, Some(2), p1.next_page_token.as_deref()).expect("page 2");
        assert_eq!(p2.items, vec![3]);
        assert_eq!(p2.next_page_token, None);

        assert!(paginate(&items, Some(0), None).is_err());
        assert!(paginate(&items, Some(1), Some("not-a-number")).is_err());
        assert!(paginate(&items, Some(1), Some("99")).is_err());
    }

    #[test]
    fn validates_temporary_credentials_mutual_exclusivity() {
        let base = TemporaryCredentials {
            expiration_time: 1_900_000_000_000,
            url: None,
            aws_temp_credentials: Some(AwsTempCredentials {
                access_key_id: "AKIA_TEST".into(),
                secret_access_key: "secret".into(),
                session_token: "token".into(),
                region: None,
            }),
            azure_user_delegation_sas: None,
            gcp_oauth_token: None,
            r2_credentials: None,
            local_credentials: None,
        };
        assert!(base.validate().is_ok());

        let none = TemporaryCredentials {
            aws_temp_credentials: None,
            ..base.clone()
        };
        assert!(none.validate().is_err());

        let both = TemporaryCredentials {
            r2_credentials: Some(R2Credentials {
                access_key_id: "id".into(),
                secret_access_key: "sec".into(),
                session_token: "tok".into(),
                endpoint: None,
                region: None,
            }),
            ..base
        };
        assert!(both.validate().is_err());
    }

    #[test]
    fn round_trips_table_ndjson() {
        let actions = vec![
            NdjsonAction::Protocol(TableProtocol {
                min_reader_version: 1,
                ..Default::default()
            }),
            NdjsonAction::MetaData(TableMetadata {
                id: "tbl-1".into(),
                name: Some("benchmark_scores".into()),
                format: TableFormatSpec {
                    provider: "parquet".into(),
                    options: BTreeMap::new(),
                },
                schema_string: "{\"type\":\"struct\",\"fields\":[]}".into(),
                version: Some(3),
                size: Some(128),
                num_files: Some(1),
                ..Default::default()
            }),
            NdjsonAction::File(TableFileAction {
                url: "http://127.0.0.1:8088/file.parquet".into(),
                id: "file-1".into(),
                size: 128,
                version: Some(3),
                expiration_timestamp: Some(1_900_000_000_000),
                ..Default::default()
            }),
            NdjsonAction::EndStreamAction(EndStreamAction {
                refresh_token: None,
                next_page_token: None,
                min_url_expiration_timestamp: Some(1_900_000_000_000),
                error_message: None,
                http_status_error_code: None,
            }),
        ];
        let ndjson = serialize_ndjson(&actions).expect("serialize");
        assert!(ndjson.contains("\"metaData\""));
        let parsed = parse_ndjson(&ndjson).expect("parse");
        assert_eq!(parsed.protocol.min_reader_version, 1);
        assert_eq!(parsed.metadata.id, "tbl-1");
        assert_eq!(parsed.files.len(), 1);
        assert!(parsed.end_stream_action.is_some());
    }

    #[test]
    fn resolves_global_distribution_region() {
        let gd = GlobalDistribution {
            primary_cloud: Some("aws".into()),
            primary_region: Some("us-east-1".into()),
            replicas: vec![
                DistributionReplica {
                    cloud: "cloudflare".into(),
                    region: "eu-west-1".into(),
                    storage_location: "r2://eu-bucket/asset/".into(),
                    priority: Some(2),
                },
                DistributionReplica {
                    cloud: "aws".into(),
                    region: "eu-west-1".into(),
                    storage_location: "s3://eu-fast-bucket/asset/".into(),
                    priority: Some(1),
                },
            ],
            replication_policy: Some("read-through".into()),
        };
        assert!(gd.validate().is_ok());
        assert_eq!(
            gd.resolve_location("s3://primary/asset/", Some("EU-WEST-1")),
            "s3://eu-fast-bucket/asset/"
        );
        assert_eq!(
            gd.resolve_location("s3://primary/asset/", Some("ap-south-1")),
            "s3://primary/asset/"
        );
    }

    #[test]
    fn computes_deterministic_bundle_sha256() {
        let mut a = BTreeMap::new();
        a.insert("SKILL.md".into(), "aaa".into());
        a.insert("scripts/run.sh".into(), "bbb".into());
        let mut b = BTreeMap::new();
        b.insert("scripts/run.sh".into(), "bbb".into());
        b.insert("SKILL.md".into(), "aaa".into());
        assert_eq!(compute_bundle_sha256(&a), compute_bundle_sha256(&b));
    }

    #[test]
    fn parses_skill_frontmatter_strictly() {
        let valid = "---\nname: hello-skill\ndescription: \"Valid skill\"\n---\n# Body\n";
        let fm = parse_skill_frontmatter(valid).expect("valid frontmatter");
        assert_eq!(fm.name, "hello-skill");
        assert_eq!(fm.description, "Valid skill");

        assert!(matches!(
            parse_skill_frontmatter("# Missing fence"),
            Err(ValidationError::InvalidFrontmatter(_))
        ));
        assert!(matches!(
            parse_skill_frontmatter("---\nname: only-name\n---\n"),
            Err(ValidationError::InvalidFrontmatter(_))
        ));
    }

    #[test]
    fn tolerates_databricks_wire_variants_and_scrubs_dapi() {
        let mv_str: ModelVersion = serde_json::from_str(
            r#"{
                "modelName": "reranker",
                "version": "2",
                "schema": "core",
                "share": "agent_hub",
                "status": "READY",
                "storageLocation": "s3://bucket/models/v2/"
            }"#,
        )
        .expect("string model version");
        assert_eq!(mv_str.version, 2);

        let creds_rfc3339: TemporaryCredentials = serde_json::from_str(
            r#"{
                "expirationTime": "2026-12-11T16:00:00Z",
                "awsTempCredentials": {
                    "accessKeyId": "AKIA123",
                    "secretAccessKey": "sec",
                    "sessionToken": "tok"
                }
            }"#,
        )
        .expect("rfc3339 expirationTime");
        assert!(creds_rfc3339.expiration_time > 0);

        let ndjson_with_unknown = "{\"protocol\":{\"minReaderVersion\":1}}\n\
            {\"metaData\":{\"id\":\"t1\",\"format\":{\"provider\":\"parquet\"},\"schemaString\":\"{}\",\"partitionColumns\":[]}}\n\
            {\"commitInfo\":{\"timestamp\":12345}}\n\
            {\"file\":{\"url\":\"https://example.invalid/p.parquet\",\"id\":\"f1\",\"partitionValues\":{},\"size\":10}}\n";
        let parsed = parse_ndjson(ndjson_with_unknown).expect("skip unknown ndjson actions");
        assert_eq!(parsed.files.len(), 1);

        let scrubbed = vcr::scrub_text(
            "token dapiabcdef12345678 and https://acct.blob.core.windows.net/c/f?sv=2024-01-01&sig=secretSig==",
        );
        assert!(!scrubbed.contains("dapiabcdef"));
        assert!(!scrubbed.contains("secretSig"));

        // Ensure signed query-param scrubbing inside NDJSON JSON preserves trailing braces/quotes!
        let ndjson_line = "{\"file\":{\"url\":\"https://bucket.0123456789abcdef0123456789abcdef.r2.cloudflarestorage.com/p.parquet?X-Amz-Signature=deadbeef&X-Amz-Credential=AKIA1234567890ABCDEF\",\"id\":\"f1\",\"size\":12}}";
        let scrubbed_ndjson = vcr::scrub_text(ndjson_line);
        assert!(!scrubbed_ndjson.contains("deadbeef"));
        assert!(!scrubbed_ndjson.contains("0123456789abcdef0123456789abcdef"));
        assert!(
            serde_json::from_str::<serde_json::Value>(&scrubbed_ndjson).is_ok(),
            "scrubbed NDJSON must remain valid JSON: {scrubbed_ndjson}"
        );

        // Planted JWT & email scrubbing
        let planted = "email alice@example.com jwt eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxMjM0NSJ9.SflKxwRJSMeKKF2QT4fwpMeJf36POk6yJV_adQssw5c";
        let scrubbed_planted = vcr::scrub_text(planted);
        assert!(!scrubbed_planted.contains("alice@example.com"));
        assert!(!scrubbed_planted.contains("eyJhbGciOi"));

        // Empty `{}` ListResponse decodes cleanly as empty items
        let empty_list: ListResponse<Volume> = serde_json::from_str("{}").expect("empty list");
        assert!(empty_list.items.is_empty());

        // Databricks error_code + ErrorInfo remediation hint
        let dbx_err: ProtocolErrorResponse = serde_json::from_str(
            r#"{
                "error_code": "INVALID_PARAMETER_VALUE",
                "message": "Unsupported table features",
                "details": [{
                    "@type": "type.googleapis.com/google.rpc.ErrorInfo",
                    "domain": "data-sharing.databricks.com",
                    "reason": "DS_UNSUPPORTED_DELTA_TABLE_FEATURES",
                    "metadata": { "dsError": "DS_UNSUPPORTED_DELTA_TABLE_FEATURES" }
                }]
            }"#,
        )
        .expect("databricks error");
        assert_eq!(
            dbx_err.ds_error_code(),
            "DS_UNSUPPORTED_DELTA_TABLE_FEATURES"
        );
        assert!(dbx_err
            .remediation_hint()
            .unwrap()
            .contains("deletionvectors"));

        // Delta responseformat=delta NDJSON with deletionVector + columnMapping
        let delta_ndjson = "{\"protocol\":{\"deltaProtocol\":{\"minReaderVersion\":3,\"minWriterVersion\":7,\"readerFeatures\":[\"deletionVectors\",\"columnMapping\"]}}}\n\
            {\"metaData\":{\"deltaMetadata\":{\"id\":\"t1\",\"format\":{\"provider\":\"parquet\"},\"schemaString\":\"{}\",\"partitionColumns\":[],\"configuration\":{\"delta.columnMapping.mode\":\"name\"}}}}\n\
            {\"file\":{\"id\":\"f1\",\"size\":42,\"deltaSingleAction\":{\"add\":{\"path\":\"https://example.invalid/a.parquet\",\"partitionValues\":{},\"size\":42,\"dataChange\":true,\"deletionVector\":{\"storageType\":\"i\",\"pathOrInlineDv\":\"wi7^\",\"sizeInBytes\":4,\"cardinality\":1}}}}}\n";
        let parsed_delta = parse_ndjson(delta_ndjson).expect("delta ndjson");
        assert_eq!(parsed_delta.column_mapping_mode(), Some("name"));
        assert_eq!(
            parsed_delta.reader_features(),
            &["deletionVectors".to_string(), "columnMapping".to_string()]
        );
        let resolved = parsed_delta.resolved_files();
        assert_eq!(resolved.len(), 1);
        assert!(resolved[0].deletion_vector.is_some());
    }

    mod proptests {
        use super::*;
        use proptest::prelude::*;

        proptest! {
            #[test]
            fn fuzz_validate_relative_path_no_panic(s in "\\PC{0,128}") {
                let res = validate_relative_path(&s);
                if let Ok(p) = res {
                    prop_assert!(!p.is_absolute());
                    prop_assert!(!p.components().any(|c| matches!(
                        c,
                        std::path::Component::ParentDir | std::path::Component::RootDir
                    )));
                }
            }

            #[test]
            fn fuzz_agent_skill_validate_no_panic(
                name in "\\PC{0,80}",
                desc in "\\PC{0,1100}",
                compat in proptest::option::of("\\PC{0,600}"),
                loc in "\\PC{0,100}",
            ) {
                let mut skill = sample_skill();
                skill.name = name;
                skill.description = desc;
                skill.compatibility = compat;
                skill.storage_location = loc;
                let _ = skill.validate();
            }

            #[test]
            fn fuzz_frontmatter_and_ndjson_no_panic(raw in "\\PC{0,512}") {
                let _ = parse_skill_frontmatter(&raw);
                let _ = parse_ndjson(&raw);
                let _ = serde_json::from_str::<ProtocolErrorResponse>(&raw);
            }

            #[test]
            fn fuzz_paginate_bounds_no_panic(
                items in prop::collection::vec(0_u8..=255, 0..64),
                max_results in proptest::option::of(0_usize..=100),
                token in proptest::option::of("\\PC{0,16}"),
            ) {
                let res = paginate(&items, max_results, token.as_deref());
                if let Ok(page) = res {
                    prop_assert!(page.items.len() <= items.len());
                }
            }

            #[test]
            fn fuzz_scrub_text_removes_planted_secrets(
                secret_suf in "[A-Za-z0-9]{12,24}",
                acct_hex in "[0-9a-f]{32}",
            ) {
                let dapi_tok = format!("dapi{secret_suf}");
                let sample = format!(
                    "Bearer {dapi_tok} user@corp.example https://dbc-test12.cloud.databricks.com \
                     https://b.{acct_hex}.r2.cloudflarestorage.com/x?X-Amz-Signature={secret_suf}"
                );
                let scrubbed = vcr::scrub_text(&sample);
                prop_assert!(!scrubbed.contains(&dapi_tok));
                prop_assert!(!scrubbed.contains(&acct_hex));
                prop_assert!(!scrubbed.contains("dbc-test12.cloud.databricks.com"));
                prop_assert!(!scrubbed.contains(&secret_suf));
            }
        }
    }
}
