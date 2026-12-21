use crate::config::ServerError;
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use hmac::{Hmac, KeyInit, Mac};
use serde::{Deserialize, Serialize};
use sha2::Sha256;
use subtle::ConstantTimeEq;

type HmacSha256 = Hmac<Sha256>;

/// Claims embedded in short-lived HMAC-signed temporary storage tokens.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ScopedTokenClaims {
    pub scope_id: String,
    pub share: String,
    pub schema: String,
    pub asset: String,
    pub kind: String,
    pub exp_ms: i64,
    pub nonce: String,
}

/// Errors produced when verifying scoped storage tokens.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TokenError {
    Malformed,
    InvalidSignature,
    Expired,
    ScopeMismatch,
}

/// Mints a compact `{payload_b64}.{hmac_hex}` scoped storage token.
pub fn mint_token(secret: &str, claims: &ScopedTokenClaims) -> Result<String, ServerError> {
    let payload_json = serde_json::to_vec(claims)
        .map_err(|err| ServerError::Config(format!("failed to serialize token claims: {err}")))?;
    let payload_b64 = URL_SAFE_NO_PAD.encode(payload_json);
    let sig_hex = sign_payload(secret, &payload_b64)?;
    Ok(format!("{payload_b64}.{sig_hex}"))
}

/// Verifies signature, expiration timestamp, and exact `scope_id` confinement.
pub fn verify_token(
    secret: &str,
    token: &str,
    expected_scope_id: &str,
    now_ms: i64,
) -> Result<ScopedTokenClaims, TokenError> {
    let Some((payload_b64, sig_hex)) = token.split_once('.') else {
        return Err(TokenError::Malformed);
    };
    if payload_b64.is_empty() || sig_hex.is_empty() {
        return Err(TokenError::Malformed);
    }
    let expected_sig = sign_payload(secret, payload_b64).map_err(|_| TokenError::Malformed)?;
    let provided_bytes = hex::decode(sig_hex).map_err(|_| TokenError::Malformed)?;
    let expected_bytes = hex::decode(&expected_sig).map_err(|_| TokenError::Malformed)?;
    if provided_bytes.len() != expected_bytes.len()
        || !bool::from(provided_bytes.ct_eq(&expected_bytes))
    {
        return Err(TokenError::InvalidSignature);
    }

    let payload_bytes = URL_SAFE_NO_PAD
        .decode(payload_b64)
        .map_err(|_| TokenError::Malformed)?;
    let claims: ScopedTokenClaims =
        serde_json::from_slice(&payload_bytes).map_err(|_| TokenError::Malformed)?;

    if claims.exp_ms <= now_ms {
        return Err(TokenError::Expired);
    }
    if claims.scope_id != expected_scope_id {
        return Err(TokenError::ScopeMismatch);
    }
    Ok(claims)
}

fn sign_payload(secret: &str, payload_b64: &str) -> Result<String, ServerError> {
    let mut mac = HmacSha256::new_from_slice(secret.as_bytes())
        .map_err(|err| ServerError::Config(format!("invalid HMAC secret: {err}")))?;
    mac.update(payload_b64.as_bytes());
    Ok(hex::encode(mac.finalize().into_bytes()))
}
