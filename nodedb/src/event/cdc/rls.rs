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
        use crate::control::security::predicate::{CompareOp, PredicateValue, RlsPredicate};
        use crate::control::security::rls::types::PolicyType;
        let qualified =
            nodedb_types::QualifiedCollection::from_request(DatabaseId::DEFAULT, "orders")
                .expect("qualified orders")
                .as_str()
                .to_string();
        RlsPolicy {
            name: "owner_read".into(),
            collection: qualified,
            display_collection: "orders".into(),
            tenant_id: 1,
            policy_type: PolicyType::Read,
            compiled_predicate: Some(RlsPredicate::Compare {
                field: "owner_id".into(),
                op: CompareOp::Eq,
                value: PredicateValue::AuthRef("username".into()),
            }),
            mode: Default::default(),
            on_deny: Default::default(),
            enabled: true,
            created_by: "owner".into(),
            created_at: 0,
        }
    }

    fn auth_for(user_id: &str) -> AuthContext {
        let identity = crate::control::security::identity::AuthenticatedIdentity::new_regular(
            1,
            user_id,
            crate::types::TenantId::new(1),
            crate::control::security::identity::AuthMethod::Trust,
            vec![crate::control::security::identity::Role::ReadOnly],
            Some(DatabaseId::DEFAULT),
            crate::control::security::identity::DatabaseSet::All,
        );
        AuthContext::from_identity(&identity, "s_cdc_rls_test".into())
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

        let crs = nodedb_crs::CrsContext::builtin_only();
        let ins = std::sync::Arc::new(make_event(
            "INSERT",
            None,
            Some(serde_json::json!({"owner_id": "u1"})),
        ));
        assert!(filter_cdc_event_rls(&store, 1, &actor_a, &crs, &ins).is_some());
        assert!(filter_cdc_event_rls(&store, 1, &actor_b, &crs, &ins).is_none());
        assert!(ins.new_value_mp.is_initialized());

        // UPDATE moving row from u1 -> u2: dropped for u1, old_value nulled for u2.
        let upd = std::sync::Arc::new(make_event(
            "UPDATE",
            Some(serde_json::json!({"owner_id": "u1", "secret": "old"})),
            Some(serde_json::json!({"owner_id": "u2"})),
        ));
        assert!(filter_cdc_event_rls(&store, 1, &actor_a, &crs, &upd).is_none());
        let upd_for_b =
            filter_cdc_event_rls(&store, 1, &actor_b, &crs, &upd).expect("u2 sees UPDATE");
        assert!(upd_for_b.old_value.is_none());
        assert!(upd_for_b.field_diffs.is_none());
        assert!(upd_for_b.new_value.is_some());

        // DELETE evaluated on old_value.
        let del = std::sync::Arc::new(make_event(
            "DELETE",
            Some(serde_json::json!({"owner_id": "u1"})),
            None,
        ));
        assert!(filter_cdc_event_rls(&store, 1, &actor_a, &crs, &del).is_some());
        assert!(filter_cdc_event_rls(&store, 1, &actor_b, &crs, &del).is_none());

        // DELETE without old_value while RLS active fails closed.
        let del_missing = std::sync::Arc::new(make_event("DELETE", None, None));
        assert!(filter_cdc_event_rls(&store, 1, &actor_a, &crs, &del_missing).is_none());
    }
}
