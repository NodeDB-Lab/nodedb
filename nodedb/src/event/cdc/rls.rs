// SPDX-License-Identifier: BUSL-1.1

//! In-memory RLS read-predicate evaluation for push change stream events.
//!
//! Uses [`CdcEvent`]'s per-instance [`CachedMsgpack`] slots so each shared
//! `Arc<CdcEvent>` encodes its `new_value`/`old_value` JSON payload to
//! MessagePack at most once across fan-out subscribers — and zero times when
//! no read policy restricts the caller.

use crate::bridge::scan_filter::ScanFilter;
use crate::control::security::auth_context::AuthContext;
use crate::control::security::rls::RlsPolicyStore;

use nodedb_types::json_msgpack::JsonValue;

use super::event::CdcEvent;

/// Per-instance lazy cache for a `CdcEvent` JSON payload encoded as MessagePack.
///
/// `Clone` and `Default` always return an empty `OnceLock` so cloning a
/// `CdcEvent` (e.g. for column redaction) never inherits unredacted bytes.
#[derive(Debug, Default)]
pub struct CachedMsgpack(std::sync::OnceLock<Option<Vec<u8>>>);

impl Clone for CachedMsgpack {
    fn clone(&self) -> Self {
        Self::default()
    }
}

impl CachedMsgpack {
    /// Return cached MessagePack bytes, encoding `value` at most once.
    pub fn get_or_encode(&self, value: &Option<serde_json::Value>) -> Option<&[u8]> {
        self.0
            .get_or_init(|| {
                value
                    .as_ref()
                    .and_then(|v| zerompk::to_msgpack_vec(&JsonValue(v.clone())).ok())
            })
            .as_deref()
    }

    /// Returns `true` if this cache slot has already been populated.
    #[cfg(test)]
    pub(crate) fn is_initialized(&self) -> bool {
        self.0.get().is_some()
    }
}

/// Return `Some(event)` when `event` may be delivered to `auth` under the
/// tenant's compiled RLS read policies for `event.collection`, or `None` when
/// filtered out.
///
/// - `INSERT`: evaluates against `new_value`.
/// - `UPDATE`: evaluates against `new_value` (an `UPDATE` that moves a row out
///   of scope fails RLS and returns `None`). If `new_value` passes while
///   `old_value` fails subscriber RLS, `old_value` is nulled out (and
///   `field_diffs` cleared) on a cloned event so previous-owner data is never
///   leaked.
/// - `DELETE`: evaluates against `old_value`; fails closed (`None`) if
///   `old_value` is absent while an RLS policy is active.
/// - Superusers and collections without active read policies return
///   `Some(Arc::clone(event))` without touching `CachedMsgpack`.
pub fn filter_cdc_event_rls(
    rls: &RlsPolicyStore,
    tenant_id: u64,
    auth: &AuthContext,
    crs: &nodedb_crs::CrsContext<'_>,
    event: &std::sync::Arc<CdcEvent>,
) -> Option<std::sync::Arc<CdcEvent>> {
    if auth.is_superuser() {
        return Some(std::sync::Arc::clone(event));
    }

    let Ok(qualified) =
        nodedb_types::QualifiedCollection::from_request(event.database_id, &event.collection)
    else {
        return None;
    };
    let compiled = match rls.combined_read_predicate_with_auth(tenant_id, qualified.as_str(), auth)
    {
        Ok(Some(bytes)) if bytes.is_empty() => return Some(std::sync::Arc::clone(event)),
        Ok(Some(bytes)) => bytes,
        // Missing required $auth.* field or unencodable filter set: fail closed.
        Ok(None) | Err(_) => return None,
    };

    let Ok(filters) = zerompk::from_msgpack::<Vec<ScanFilter>>(&compiled) else {
        return None;
    };

    if event.op == "DELETE" {
        let image = event.old_value_mp.get_or_encode(&event.old_value)?;
        return ScanFilter::all_match_binary(&filters, image, crs)
            .unwrap_or(false)
            .then(|| std::sync::Arc::clone(event));
    }

    let new_image = event.new_value_mp.get_or_encode(&event.new_value)?;
    if !ScanFilter::all_match_binary(&filters, new_image, crs).unwrap_or(false) {
        return None;
    }

    if event.op == "UPDATE" && event.old_value.is_some() {
        let old_visible = event
            .old_value_mp
            .get_or_encode(&event.old_value)
            .is_some_and(|old_image| {
                ScanFilter::all_match_binary(&filters, old_image, crs).unwrap_or(false)
            });
        if !old_visible {
            let mut sanitized = CdcEvent::clone(event);
            sanitized.old_value = None;
            sanitized.field_diffs = None;
            return Some(std::sync::Arc::new(sanitized));
        }
    }

    Some(std::sync::Arc::clone(event))
}

#[cfg(test)]
#[path = "rls_tests.rs"]
mod tests;
