//! Async Rust client for OpenSharing v2 servers, `.share` profiles,
//! temporary credential caching, governed skill mounting, and audited eval fetches.
//!
//! # Examples
//!
//! ```
//! use opensharing_client::parse_three_part_name;
//! use opensharing_proto::DeltaSharingCapabilities;
//!
//! let (share, schema, table) = parse_three_part_name("agent_hub.core.benchmark_scores").unwrap();
//! assert_eq!((share.as_str(), schema.as_str(), table.as_str()), ("agent_hub", "core", "benchmark_scores"));
//!
//! let caps = DeltaSharingCapabilities::parse("responseformat=delta;readerfeatures=deletionvectors,columnmapping");
//! assert!(caps.wants_delta());
//! ```
//!
//! ```no_run
//! use opensharing_client::{OpenSharingClient, ResponseFormatMode};
//! use opensharing_proto::TableQueryRequest;
//! use std::path::Path;
//!
//! # async fn demo() -> Result<(), Box<dyn std::error::Error>> {
//! let client = OpenSharingClient::from_profile_path(Path::new("examples/sample.share"))?;
//! let res = client
//!     .read_table_rows("agent_hub", "core", "benchmark_scores", &TableQueryRequest::default(), ResponseFormatMode::Delta)
//!     .await?;
//! println!("rows={}", res.rows.len());
//! # Ok(())
//! # }
//! ```

pub mod cache;
pub mod client;
pub mod cloud_storage;
pub mod delta_reader;
pub mod error;

pub use cache::CredentialCache;
pub use client::{
    parse_ls_target, parse_three_part_name, verify_lockfile, CaptureReport, EvalAuditEntry,
    MountOptions, MountReport, OpenSharingClient, ProtoCheckResult, ProviderCapabilities,
    PullReport, ResponseFormatMode, TableBatchesResult, TableReadOptions, TableReadResult,
    VerifyReport,
};
pub use cloud_storage::build_scoped_cloud_store;
pub use delta_reader::{
    append_cdf_metadata_columns, batches_to_json_rows, decode_deletion_vector_bytes,
    decode_external_dv_slice, decode_inline_dv, is_internal_delta_column, parse_column_id_mapping,
    parse_column_mapping, parse_column_types, read_parquet_with_delta_features,
    read_parquet_with_options, resolve_external_dv_location, strip_internal_delta_columns,
    strip_internal_delta_columns_from_batch, write_batches_to_parquet,
};
pub use error::ClientError;

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Utc;
    use opensharing_proto::{
        AwsTempCredentials, AzureUserDelegationSas, GcpOauthToken, LocalScopedCredentials,
        R2Credentials, TemporaryCredentials,
    };

    #[test]
    fn credential_cache_respects_refresh_buffer() {
        let cache = CredentialCache::new(30_000);
        let now = Utc::now().timestamp_millis();
        let fresh = TemporaryCredentials {
            expiration_time: now + 60_000,
            url: None,
            aws_temp_credentials: None,
            azure_user_delegation_sas: None,
            gcp_oauth_token: None,
            r2_credentials: None,
            local_credentials: Some(LocalScopedCredentials {
                endpoint: "http://127.0.0.1:8088/_opensharing_storage/k".into(),
                access_token: "tok".into(),
                scope_prefix: "file://examples/skills/hello-skill/".into(),
            }),
        };
        cache.put("k".into(), fresh.clone());
        assert!(cache.get_valid("k", now).is_some());
        // Within 30s buffer => treated as stale so client refreshes proactively.
        assert!(cache.get_valid("k", now + 35_000).is_none());

        let stale = TemporaryCredentials {
            expiration_time: now + 10_000,
            ..fresh
        };
        cache.put("k2".into(), stale);
        assert!(cache.get_valid("k2", now).is_none());
    }

    #[test]
    fn parses_cli_target_formats() {
        assert_eq!(
            parse_three_part_name("agent_hub.core.hello-skill").unwrap(),
            ("agent_hub".into(), "core".into(), "hello-skill".into())
        );
        assert!(parse_three_part_name("agent_hub.core").is_err());
        assert_eq!(parse_ls_target(None).unwrap(), (None, None));
        assert_eq!(
            parse_ls_target(Some("agent_hub")).unwrap(),
            (Some("agent_hub".into()), None)
        );
        assert_eq!(
            parse_ls_target(Some("agent_hub.core")).unwrap(),
            (Some("agent_hub".into()), Some("core".into()))
        );
    }

    #[test]
    fn builds_scoped_cloud_stores_offline_for_all_providers() {
        let aws_creds = TemporaryCredentials {
            expiration_time: 1_900_000_000_000,
            url: None,
            aws_temp_credentials: Some(AwsTempCredentials {
                access_key_id: "AKIA_TEST".into(),
                secret_access_key: "sec".into(),
                session_token: "tok".into(),
                region: Some("us-west-2".into()),
            }),
            azure_user_delegation_sas: None,
            gcp_oauth_token: None,
            r2_credentials: None,
            local_credentials: None,
        };
        assert!(build_scoped_cloud_store("s3://my-bucket/skills/hello/", &aws_creds).is_ok());
        assert!(build_scoped_cloud_store("s3a://my-bucket/tables/scores/", &aws_creds).is_ok());
        assert!(build_scoped_cloud_store("gs://wrong-scheme/path/", &aws_creds).is_err());

        let r2_creds = TemporaryCredentials {
            aws_temp_credentials: None,
            r2_credentials: Some(R2Credentials {
                access_key_id: "id".into(),
                secret_access_key: "sec".into(),
                session_token: "tok".into(),
                endpoint: Some("https://acct.r2.cloudflarestorage.com".into()),
                region: Some("auto".into()),
            }),
            ..aws_creds.clone()
        };
        assert!(build_scoped_cloud_store("r2://r2-bucket/models/v1/", &r2_creds).is_ok());
        assert!(build_scoped_cloud_store(
            "r2://databricks-explorer@acctid.r2.cloudflarestorage.com/opensharing/tbl/",
            &TemporaryCredentials {
                r2_credentials: Some(R2Credentials {
                    access_key_id: "id".into(),
                    secret_access_key: "sec".into(),
                    session_token: "tok".into(),
                    endpoint: None,
                    region: None,
                }),
                ..r2_creds
            }
        )
        .is_ok());

        let azure_creds = TemporaryCredentials {
            aws_temp_credentials: None,
            azure_user_delegation_sas: Some(AzureUserDelegationSas {
                sas_token: "?sv=2024-01-01&se=2026-12-12T00:00:00Z&sp=rl&sig=abc123".into(),
            }),
            ..aws_creds.clone()
        };
        assert!(build_scoped_cloud_store(
            "abfss://mycontainer@myacct.dfs.core.windows.net/volumes/eval/",
            &azure_creds
        )
        .is_ok());
        assert!(build_scoped_cloud_store(
            "https://myacct.blob.core.windows.net/mycontainer/volumes/eval/",
            &azure_creds
        )
        .is_ok());

        let gcp_creds = TemporaryCredentials {
            aws_temp_credentials: None,
            gcp_oauth_token: Some(GcpOauthToken {
                oauth_token: "ya29.test_token".into(),
            }),
            ..aws_creds
        };
        assert!(build_scoped_cloud_store("gs://gcs-bucket/skills/hello/", &gcp_creds).is_ok());
    }

    mod proptests {
        use super::*;
        use proptest::prelude::*;

        proptest! {
            #[test]
            fn fuzz_deletion_vectors_and_column_mapping_no_panic(
                inline in "\\PC{0,128}",
                bytes in prop::collection::vec(any::<u8>(), 0..256),
                offset in 0_u64..64,
                size in 0_usize..256,
                schema in "\\PC{0,256}",
            ) {
                let _ = decode_inline_dv(&inline);
                let _ = decode_external_dv_slice(&bytes, offset, size);
                let _ = delta_reader::parse_column_mapping(&schema);
            }
        }
    }
}
