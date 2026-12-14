use regex::Regex;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// Recorded HTTP VCR cassette for OpenSharing / Databricks interop conformance tests.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct VcrCassette {
    pub protocol_version: String,
    pub provider: String,
    pub recorded_at: String,
    pub interactions: Vec<VcrInteraction>,
}

/// Single HTTP request/response pair in a VCR cassette.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct VcrInteraction {
    pub name: String,
    pub request: VcrRequest,
    pub response: VcrResponse,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct VcrRequest {
    pub method: String,
    pub path: String,
    #[serde(default)]
    pub headers: BTreeMap<String, String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub body: Option<serde_json::Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct VcrResponse {
    pub status: u16,
    #[serde(default)]
    pub headers: BTreeMap<String, String>,
    pub body: serde_json::Value,
}

/// Scrubs bearer tokens, cloud STS/SAS/OAuth/R2 credentials, JWTs, emails,
/// signed URL tokens, R2 account IDs, and Databricks workspace hostnames from
/// arbitrary text before saving VCR fixtures or reports.
pub fn scrub_text(input: &str) -> String {
    let patterns: &[(&str, &str)] = &[
        (
            r"(?i)Bearer\s+[A-Za-z0-9._~+/=-]+",
            "Bearer REDACTED_BEARER_TOKEN",
        ),
        (
            r#""(accessKeyId|secretAccessKey|sessionToken|sasToken|oauthToken|accessToken|bearerToken)"\s*:\s*"[^"]+""#,
            r#""$1": "REDACTED_CREDENTIAL""#,
        ),
        (r"\b(AKIA|ASIA)[0-9A-Z]{12,}\b", "REDACTED_AWS_KEY"),
        (r"\bdapi[A-Za-z0-9_-]{8,}\b", "REDACTED_DATABRICKS_TOKEN"),
        (
            r"\beyJ[A-Za-z0-9_-]{10,}\.eyJ[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,}\b",
            "REDACTED_JWT",
        ),
        (
            r#"([?&](?:token|sig|sv|se|sp|sr|skoid|sktid|skt|ske|sks|skv|X-Amz-Signature|X-Amz-Credential|X-Amz-Security-Token)=)[^&\s"'\}\],;\\]+"#,
            "${1}REDACTED_SIGNATURE",
        ),
        (
            r"\b[0-9a-f]{32}\.r2\.cloudflarestorage\.com\b",
            "REDACTED_R2_ACCOUNT.r2.cloudflarestorage.com",
        ),
        (
            r"https?://[A-Za-z0-9.-]+\.(?:azuredatabricks\.net|cloud\.databricks\.com|gcp\.databricks\.com)",
            "https://REDACTED_WORKSPACE_HOST",
        ),
        (
            r"\b[A-Za-z0-9._%+-]+@(?:[A-Za-z0-9-]+\.)+[A-Za-z]{2,}\b",
            "REDACTED_EMAIL",
        ),
    ];

    let mut out = input.to_string();
    for (pat, repl) in patterns {
        let re = Regex::new(pat).expect("valid scrubber regex");
        out = re.replace_all(&out, *repl).into_owned();
    }
    out
}

/// Recursively scrubs sensitive fields in a [`VcrCassette`].
pub fn scrub_cassette(cassette: &VcrCassette) -> VcrCassette {
    let interactions = cassette
        .interactions
        .iter()
        .map(|ix| VcrInteraction {
            name: ix.name.clone(),
            request: VcrRequest {
                method: ix.request.method.clone(),
                path: scrub_text(&ix.request.path),
                headers: ix
                    .request
                    .headers
                    .iter()
                    .map(|(k, v)| {
                        let val = if k.eq_ignore_ascii_case("authorization") {
                            "Bearer REDACTED_BEARER_TOKEN".to_string()
                        } else {
                            scrub_text(v)
                        };
                        (k.clone(), val)
                    })
                    .collect(),
                body: ix.request.body.as_ref().map(scrub_json),
            },
            response: VcrResponse {
                status: ix.response.status,
                headers: ix
                    .response
                    .headers
                    .iter()
                    .map(|(k, v)| (k.clone(), scrub_text(v)))
                    .collect(),
                body: scrub_json(&ix.response.body),
            },
        })
        .collect();

    VcrCassette {
        protocol_version: cassette.protocol_version.clone(),
        provider: scrub_text(&cassette.provider),
        recorded_at: cassette.recorded_at.clone(),
        interactions,
    }
}

fn scrub_json(val: &serde_json::Value) -> serde_json::Value {
    match val {
        serde_json::Value::String(s) => serde_json::Value::String(scrub_text(s)),
        serde_json::Value::Array(arr) => {
            serde_json::Value::Array(arr.iter().map(scrub_json).collect())
        }
        serde_json::Value::Object(map) => {
            let mut out = serde_json::Map::new();
            for (k, v) in map {
                let scrubbed_v = if matches!(
                    k.as_str(),
                    "accessKeyId"
                        | "secretAccessKey"
                        | "sessionToken"
                        | "sasToken"
                        | "oauthToken"
                        | "accessToken"
                        | "bearerToken"
                ) {
                    serde_json::Value::String("REDACTED_CREDENTIAL".to_string())
                } else {
                    scrub_json(v)
                };
                out.insert(k.clone(), scrubbed_v);
            }
            serde_json::Value::Object(out)
        }
        other => other.clone(),
    }
}
