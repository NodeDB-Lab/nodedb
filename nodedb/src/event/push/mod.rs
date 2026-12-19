// SPDX-License-Identifier: BUSL-1.1

pub mod concurrency;
pub mod dlq;
pub mod error;
pub mod fcm;
pub mod fcm_validate;
pub mod oauth;
pub mod retention;
pub mod retry_queue;
pub mod secret;
pub mod sink;
mod sink_dispatch;
pub mod store_ops;
pub mod types;
pub mod worker;
mod worker_retry;
mod worker_retry_persist;

pub use dlq::{DEFAULT_MAX_ENTRIES, PushDlq, PushQueueEntry, PushQueues, PushRetryQueue};
pub use error::PushError;
pub use fcm::{FCM_CLIENT_OPTIONS, FCM_DEFAULT_BASE_URL, FcmClient};
pub use fcm_validate::{
    DEFAULT_TTL_SECS, DeliveryOutcome, FcmSendRequest, FcmTarget, MAX_FCM_PAYLOAD_BYTES,
    MAX_TOKEN_LEN, MAX_TOPIC_LEN, MAX_TTL_SECS, PushPriority, build_fcm_v1_payload_bytes,
    is_reserved_data_key, is_valid_topic,
};
pub use oauth::{FcmOAuthCache, build_rs256_jwt};
pub use retention::{
    DELIVERIES_RETENTION_MS, OUTBOX_RETENTION_MS, RETENTION_GC_INTERVAL, prune_expired_push_rows,
    retention_cutoff_ms,
};
pub use secret::{
    GOOGLE_OAUTH_TOKEN_URI, ParsedServiceAccount, fcm_aad, open_fcm_private_key,
    parse_service_account_json, seal_fcm_provider,
};
pub use sink::{
    ParsedOutboxDoc, SINK_BATCH_SIZE, SINK_POLL_INTERVAL, parse_outbox_doc, push_consumer_group,
    spawn_push_sink_loop,
};
pub use store_ops::{
    DeliveryStatusUpdate, PUSH_DELIVERIES_COLLECTION, PUSH_DEVICES_COLLECTION,
    PUSH_OUTBOX_COLLECTION, PUSH_OUTBOX_STREAM, PushDeviceRow, build_delivery_status_doc,
    decode_scan_rows, delivery_doc_key, device_doc_key, encode_scan_filters,
    ensure_push_collections, ensure_push_outbox_stream, eq_scan_filter,
    fetch_active_devices_for_users, is_delivery_already_sent, mark_device_invalidated, now_unix_ms,
    parse_device_row, scan_push_collection_page, upsert_delivery_status,
};
pub use types::{
    EncryptedFcmProvider, FCM_PROVIDER_NAME, FcmProviderView, ProviderHealth, PushProviderKey,
    PushProviderRegistry,
};
pub use worker::{
    BASE_BACKOFF_MS, GLOBAL_CONCURRENCY_LIMIT, MAX_BACKOFF_MS, MAX_RETRIES, PushConcurrency,
    PushDispatchSink, PushOutboxItem, RETRY_BATCH_SIZE, RETRY_POLL_INTERVAL_MS, ResolvedPushTarget,
    TargetDispatchResult, compute_retry_delay_ms, dispatch_outbox_item, handle_single_target,
    parse_priority, spawn_push_retry_loop,
};
