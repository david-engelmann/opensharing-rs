use opensharing_proto::vcr::{
    scrub_cassette, scrub_text, VcrCassette, VcrInteraction, VcrRequest, VcrResponse,
};
use opensharing_proto::{
    parse_ndjson, AgentSkill, GetShareResponse, ListResponse, Model, ModelVersion,
    ProtocolErrorResponse, Schema, Share, TemporaryCredentials, Volume,
};
use std::collections::BTreeMap;
use std::path::PathBuf;

#[test]
fn scrubs_all_sensitive_credentials_and_hostnames() {
    let raw_ndjson = "{\"file\":{\"url\":\"https://adb-1234567890.12.azuredatabricks.net/data/part.parquet?X-Amz-Signature=deadbeef99&X-Amz-Credential=AKIAIOSFODNN7EXAMPLE\",\"id\":\"1\",\"partitionValues\":{},\"size\":10}}";
    let scrubbed_ndjson = scrub_text(raw_ndjson);
    assert!(!scrubbed_ndjson.contains("adb-1234567890"));
    assert!(!scrubbed_ndjson.contains("deadbeef99"));
    assert!(!scrubbed_ndjson.contains("AKIAIOSFODNN7EXAMPLE"));

    let raw_cassette = VcrCassette {
        protocol_version: "2.0".into(),
        provider: "databricks-live".into(),
        recorded_at: "2026-12-10T00:00:00Z".into(),
        interactions: vec![VcrInteraction {
            name: "secret_sample".into(),
            request: VcrRequest {
                method: "POST".into(),
                path: "/api/2.0/sharing/shares/s/schemas/c/skills/k/temporary-skill-credentials"
                    .into(),
                headers: BTreeMap::from([(
                    "authorization".into(),
                    "Bearer dapi0123456789secret".into(),
                )]),
                body: None,
            },
            response: VcrResponse {
                status: 200,
                headers: BTreeMap::from([(
                    "x-workspace".into(),
                    "https://dbc-abc123.cloud.databricks.com".into(),
                )]),
                body: serde_json::json!({
                    "expirationTime": 1900000000000_i64,
                    "awsTempCredentials": {
                        "accessKeyId": "ASIA1234567890SECRET",
                        "secretAccessKey": "super-secret-aws-key",
                        "sessionToken": "super-secret-session-token"
                    },
                    "url": "https://bucket.0123456789abcdef0123456789abcdef.r2.cloudflarestorage.com/obj?X-Amz-Signature=sigsecret&token=toksecret",
                    "jwt": "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJzdWIiOiIxMjM0NTY3ODkwIn0.dozjgNryP4J3jVmNHl0w5N_XgL0n3I9PlFUP0THsR8U",
                    "ownerEmail": "alice.secret@example.org",
                    "otherHost": "https://adb-9876543210.1.azuredatabricks.net/api/2.0/sharing",
                    "gcpHost": "https://dbc-gcp123.gcp.databricks.com/api/2.0/sharing"
                }),
            },
        }],
    };

    let scrubbed = scrub_cassette(&raw_cassette);
    let serialized = serde_json::to_string(&scrubbed).expect("serialize");
    for forbidden in [
        "dapi0123456789secret",
        "dbc-abc123.cloud.databricks.com",
        "adb-9876543210.1.azuredatabricks.net",
        "dbc-gcp123.gcp.databricks.com",
        "ASIA1234567890SECRET",
        "super-secret-aws-key",
        "super-secret-session-token",
        "sigsecret",
        "toksecret",
        "0123456789abcdef0123456789abcdef",
        "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9",
        "alice.secret@example.org",
    ] {
        assert!(
            !serialized.contains(forbidden),
            "scrubbed cassette leaked '{forbidden}'"
        );
    }
}

#[test]
fn validates_scrubbed_opensharing_v2_sample_cassette() {
    let fixture_path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../tests/conformance/fixtures/opensharing_v2_sample.json");
    let raw = std::fs::read_to_string(&fixture_path).expect("read sample cassette");
    assert!(!raw.contains("AKIA"));
    assert!(!raw.contains("ASIA"));
    assert!(!raw.contains("azuredatabricks.net"));
    assert!(!raw.contains("cloud.databricks.com"));

    let cassette: VcrCassette = serde_json::from_str(&raw).expect("parse cassette");
    assert_eq!(cassette.interactions.len(), 14);

    for ix in &cassette.interactions {
        match ix.name.as_str() {
            "list_shares" => {
                let parsed: ListResponse<Share> =
                    serde_json::from_value(ix.response.body.clone()).expect("list_shares");
                assert_eq!(parsed.items.len(), 1);
            }
            "get_share" => {
                let parsed: GetShareResponse =
                    serde_json::from_value(ix.response.body.clone()).expect("get_share");
                assert_eq!(parsed.share.name, "agent_hub");
            }
            "list_schemas" => {
                let parsed: ListResponse<Schema> =
                    serde_json::from_value(ix.response.body.clone()).expect("list_schemas");
                assert_eq!(parsed.items[0].name, "core");
            }
            "query_table" => {
                let ndjson = ix.response.body.as_str().expect("ndjson string");
                let parsed = parse_ndjson(ndjson).expect("valid ndjson");
                assert_eq!(parsed.files.len(), 1);
            }
            "get_volume" => {
                let parsed: Volume =
                    serde_json::from_value(ix.response.body.clone()).expect("get_volume");
                parsed.validate().expect("valid volume");
            }
            "get_model" => {
                let parsed: Model =
                    serde_json::from_value(ix.response.body.clone()).expect("get_model");
                parsed.validate().expect("valid model");
            }
            "get_model_version" => {
                let parsed: ModelVersion =
                    serde_json::from_value(ix.response.body.clone()).expect("get_model_version");
                parsed.validate().expect("valid model version");
            }
            "get_skill" => {
                let parsed: AgentSkill =
                    serde_json::from_value(ix.response.body.clone()).expect("get_skill");
                parsed.validate().expect("valid skill");
            }
            "vend_volume_credentials" | "vend_model_credentials" | "vend_skill_credentials" => {
                let parsed: TemporaryCredentials =
                    serde_json::from_value(ix.response.body.clone()).expect("temp creds");
                parsed.validate().expect("valid temp creds");
            }
            "error_401" | "error_403" | "error_404" => {
                let parsed: ProtocolErrorResponse =
                    serde_json::from_value(ix.response.body.clone()).expect("error envelope");
                assert!(!parsed.error_code.is_empty());
            }
            other => panic!("unexpected fixture interaction '{other}'"),
        }
    }
}

#[test]
fn validates_all_databricks_live_cassettes() {
    let live_dir =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../tests/conformance/databricks_live");
    if !live_dir.is_dir() {
        return;
    }

    for entry in std::fs::read_dir(&live_dir).expect("read databricks_live") {
        let entry = entry.expect("dir entry");
        let path = entry.path();
        if path.extension().and_then(|e| e.to_str()) != Some("json") {
            continue;
        }
        let raw = std::fs::read_to_string(&path).expect("read live cassette");
        for forbidden in [
            "AKIA",
            "ASIA",
            "dapi",
            "eyJ",
            "azuredatabricks.net",
            "cloud.databricks.com",
            "gcp.databricks.com",
        ] {
            assert!(
                !raw.contains(forbidden),
                "live cassette '{}' contains unredacted token/host '{forbidden}'",
                path.display()
            );
        }
        let cassette: VcrCassette =
            serde_json::from_str(&raw).expect("parse live databricks cassette");
        assert!(
            !cassette.interactions.is_empty(),
            "live cassette '{}' has no interactions",
            path.display()
        );
        for ix in &cassette.interactions {
            if ix.response.status >= 400 && !ix.response.body.is_null() {
                if ix.response.body.is_object() {
                    let err: ProtocolErrorResponse =
                        serde_json::from_value(ix.response.body.clone()).unwrap_or_else(|e| {
                            panic!(
                                "interaction '{}' (status {}) invalid error body: {e}",
                                ix.name, ix.response.status
                            )
                        });
                    assert!(!err.error_code.is_empty());
                }
                continue;
            }
            if ix.response.status == 200 {
                match ix.name.as_str() {
                    "list_shares" => {
                        let _: ListResponse<Share> =
                            serde_json::from_value(ix.response.body.clone()).expect("list_shares");
                    }
                    "get_share" => {
                        let _: GetShareResponse =
                            serde_json::from_value(ix.response.body.clone()).expect("get_share");
                    }
                    "list_schemas" => {
                        let _: ListResponse<Schema> =
                            serde_json::from_value(ix.response.body.clone()).expect("list_schemas");
                    }
                    "list_volumes" => {
                        let _: ListResponse<Volume> =
                            serde_json::from_value(ix.response.body.clone()).expect("list_volumes");
                    }
                    name if name.ends_with("_metadata")
                        || name.ends_with("_query")
                        || name == "get_table_metadata"
                        || name == "query_table" =>
                    {
                        if let Some(ndjson) = ix.response.body.as_str() {
                            parse_ndjson(ndjson).unwrap_or_else(|e| {
                                panic!("interaction '{name}' invalid ndjson: {e}")
                            });
                        }
                    }
                    _ => {}
                }
            }
        }
    }
}
