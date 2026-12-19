// SPDX-License-Identifier: BUSL-1.1

//! Error types for push notification provider configuration and OAuth2 token minting.

use crate::control::security::egress::EgressError;
use crate::control::security::source_credential::SealError;

/// Errors returned by push provider validation, sealing, OAuth2 token minting,
/// and FCM HTTP v1 dispatch.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum PushError {
    #[error("push provider encryption key is not configured ([credential_encryption] key_path)")]
    EncryptionKeyMissing,
    #[error("invalid service account JSON: {detail}")]
    InvalidServiceAccount { detail: String },
    #[error("invalid RSA PKCS#8 private key PEM: {detail}")]
    InvalidPrivateKey { detail: String },
    #[error("push provider secret seal/open failed: {0}")]
    Seal(#[from] SealError),
    #[error("push provider OAuth2 JWT signing failed: {detail}")]
    JwtSign { detail: String },
    #[error("push provider OAuth2 token exchange failed: {detail}")]
    TokenExchange { detail: String },
    #[error("push provider OAuth2 response invalid: {detail}")]
    InvalidTokenResponse { detail: String },
    #[error("push provider not found for database {database_id}, tenant {tenant_id}")]
    ProviderNotFound { database_id: u64, tenant_id: u64 },
    #[error("invalid FCM push payload: {detail}")]
    InvalidPayload { detail: String },
    #[error("failed to initialize FCM HTTP client: {detail}")]
    ClientInit { detail: String },
    #[error("FCM outbound request refused by egress policy: {0}")]
    Egress(#[from] EgressError),
    #[error("push storage operation failed: {detail}")]
    Storage { detail: String },
}
