// SPDX-License-Identifier: BUSL-1.1

pub mod error;
pub mod fcm;
pub mod fcm_validate;
pub mod oauth;
pub mod secret;
pub mod types;

pub use error::PushError;
pub use fcm::{FCM_CLIENT_OPTIONS, FCM_DEFAULT_BASE_URL, FcmClient};
pub use fcm_validate::{
    DEFAULT_TTL_SECS, DeliveryOutcome, FcmSendRequest, FcmTarget, MAX_FCM_PAYLOAD_BYTES,
    MAX_TOKEN_LEN, MAX_TOPIC_LEN, MAX_TTL_SECS, PushPriority, build_fcm_v1_payload_bytes,
    is_reserved_data_key, is_valid_topic,
};
pub use oauth::{FcmOAuthCache, build_rs256_jwt};
pub use secret::{
    GOOGLE_OAUTH_TOKEN_URI, ParsedServiceAccount, fcm_aad, open_fcm_private_key,
    parse_service_account_json, seal_fcm_provider,
};
pub use types::{
    EncryptedFcmProvider, FCM_PROVIDER_NAME, FcmProviderView, ProviderHealth, PushProviderKey,
    PushProviderRegistry,
};
