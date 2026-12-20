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

/// Return `true` when `event` may be delivered to `auth` under the tenant's
/// compiled RLS read policies for `event.collection`.
///
/// - `INSERT` / `UPDATE`: evaluates against `new_value` (an `UPDATE` that moves
///   a row out of scope fails RLS and is dropped).
/// - `DELETE`: evaluates against `old_value`; fails closed (`false`) if
///   `old_value` is absent while an RLS policy is active.
/// - Superusers and collections without active read policies return `true`
///   without touching `CachedMsgpack`.
pub fn cdc_event_passes_rls(
    rls: &RlsPolicyStore,
    tenant_id: u64,
    auth: &AuthContext,
    event: &CdcEvent,
) -> bool {
    if auth.is_superuser() {
        return true;
    }

    let Ok(qualified) =
        nodedb_types::QualifiedCollection::from_request(event.database_id, &event.collection)
    else {
        return false;
    };
    let compiled = match rls.combined_read_predicate_with_auth(tenant_id, qualified.as_str(), auth)
    {
        Ok(Some(bytes)) if bytes.is_empty() => return true,
        Ok(Some(bytes)) => bytes,
        // Missing required $auth.* field or unencodable filter set: fail closed.
        Ok(None) | Err(_) => return false,
    };

    let (slot, value): (&CachedMsgpack, &Option<serde_json::Value>) = if event.op == "DELETE" {
        (&event.old_value_mp, &event.old_value)
    } else {
        (&event.new_value_mp, &event.new_value)
    };

    let Some(image) = slot.get_or_encode(value) else {
        // Active RLS policy with no row image to prove visibility: fail closed.
        return false;
    };

    let Ok(filters) = zerompk::from_msgpack::<Vec<ScanFilter>>(&compiled) else {
        return false;
    };
    let crs = nodedb_crs::CrsContext::builtin_only();
    ScanFilter::all_match_binary(&filters, image, &crs).unwrap_or(false)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::control::security::rls::RlsPolicy;
    use crate::event::EventSource;
    use crate::types::DatabaseId;

    fn make_event(
        op: &str,
        old_val: Option<serde_json::Value>,
        new_val: Option<serde_json::Value>,
    ) -> CdcEvent {
        CdcEvent {
            sequence: 1,
            partition: 0,
            collection: "orders".into(),
            op: op.into(),
            row_id: "o-1".into(),
            event_time: 1_700_000_000_000,
            lsn: 10,
            index: 10,
            epoch: 1,
            database_id: DatabaseId::DEFAULT,
            tenant_id: 1,
            source: EventSource::User,
            new_value: new_val,
            old_value: old_val,
            new_value_mp: CachedMsgpack::default(),
            old_value_mp: CachedMsgpack::default(),
            schema_version: 0,
            field_diffs: None,
            system_time_ms: None,
            valid_time_ms: None,
        }
    }

    fn owner_policy() -> RlsPolicy {
        let qualified =
            nodedb_types::QualifiedCollection::from_request(DatabaseId::DEFAULT, "orders")
                .expect("qualified orders")
                .as_str()
                .to_string();
        RlsPolicy {
            name: "owner_read".into(),
            collection: qualified,
            tenant_id: 1,
            predicate: "owner_id = $auth.user_id".into(),
            for_read: true,
            for_write: false,
            roles: vec![],
        }
    }

    fn auth_for(user_id: &str) -> AuthContext {
        AuthContext::for_user(1, user_id.into(), vec!["reader".into()])
    }

    #[test]
    fn cached_msgpack_clone_returns_empty_slot() {
        let ev = make_event("INSERT", None, Some(serde_json::json!({"owner_id": "u1"})));
        assert!(ev.new_value_mp.get_or_encode(&ev.new_value).is_some());
        let cloned = ev.clone();
        assert!(!cloned.new_value_mp.is_initialized());
        assert!(!cloned.old_value_mp.is_initialized());
    }

    #[test]
    fn insert_update_delete_rls_filtering() {
        let store = RlsPolicyStore::new();
        let _ = store.create_policy(owner_policy());
        let actor_a = auth_for("u1");
        let actor_b = auth_for("u2");

        let ins = make_event("INSERT", None, Some(serde_json::json!({"owner_id": "u1"})));
        assert!(cdc_event_passes_rls(&store, 1, &actor_a, &ins));
        assert!(!cdc_event_passes_rls(&store, 1, &actor_b, &ins));
        assert!(ins.new_value_mp.is_initialized());

        // UPDATE moving row from u1 -> u2: evaluated on new_value.
        let upd = make_event(
            "UPDATE",
            Some(serde_json::json!({"owner_id": "u1"})),
            Some(serde_json::json!({"owner_id": "u2"})),
        );
        assert!(!cdc_event_passes_rls(&store, 1, &actor_a, &upd));
        assert!(cdc_event_passes_rls(&store, 1, &actor_b, &upd));

        // DELETE evaluated on old_value.
        let del = make_event("DELETE", Some(serde_json::json!({"owner_id": "u1"})), None);
        assert!(cdc_event_passes_rls(&store, 1, &actor_a, &del));
        assert!(!cdc_event_passes_rls(&store, 1, &actor_b, &del));

        // DELETE without old_value while RLS active fails closed.
        let del_missing = make_event("DELETE", None, None);
        assert!(!cdc_event_passes_rls(&store, 1, &actor_a, &del_missing));
    }
}
