use std::sync::Arc;

use nodedb_physical::physical_plan::KvOp;

use crate::bridge::dispatch::Dispatcher;
use crate::control::security::identity::{AuthMethod, AuthenticatedIdentity, DatabaseSet, Role};
use crate::types::{DatabaseId, TenantId};
use crate::wal::WalManager;

use super::*;

/// Caller must keep the `TempDir` guard alive, or the WAL's backing file
/// is removed out from under it.
fn test_state() -> (Arc<SharedState>, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("create test directory");
    let wal = Arc::new(
        WalManager::open_for_testing(&dir.path().join("test.wal")).expect("open test WAL"),
    );
    let (dispatcher, _data_sides) = Dispatcher::new(1, 64);
    let state = SharedState::new(dispatcher, wal).expect("construct shared state");
    (state, dir)
}

fn regular_identity(user_id: u64) -> AuthenticatedIdentity {
    AuthenticatedIdentity::new_regular(
        user_id,
        "regular-user",
        TenantId::new(1),
        AuthMethod::ScramSha256,
        vec![Role::ReadWrite],
        None,
        DatabaseSet::All,
    )
}

fn internal_service_identity(user_id: u64) -> AuthenticatedIdentity {
    AuthenticatedIdentity::new_internal_service(
        user_id,
        "internal-service",
        TenantId::new(1),
        vec![],
        false,
        None,
        AuthenticatedIdentity::default_database_set(false),
    )
}

fn kv_get_plan() -> PhysicalPlan {
    PhysicalPlan::Kv(KvOp::Get {
        collection: nodedb_types::QualifiedCollection::new(DatabaseId::DEFAULT, "widgets"),
        key: Vec::new(),
        rls_filters: Vec::new(),
        surrogate_ceiling: None,
        system_time: nodedb_types::SystemTimeScope::Current,
    })
}

/// A plan with no extractable collection (a graph hop carries no
/// top-level collection field).
fn no_collection_plan() -> PhysicalPlan {
    PhysicalPlan::Meta(nodedb_physical::physical_plan::MetaOp::CreateSnapshot)
}

/// `metering_config` has no live-mutation path by design; reach in via
/// `Arc::get_mut` while the test is the sole owner.
fn enable_metering(state: &mut Arc<SharedState>) {
    Arc::get_mut(state)
        .expect("sole owner in test")
        .metering_config
        .enabled = true;
}

fn scope_for<'a>(
    identity: &'a AuthenticatedIdentity,
    state: &'a SharedState,
) -> RequestAuthScope<'a> {
    RequestAuthScope::for_database(identity, state.auth_stores(), DatabaseId::DEFAULT)
        .expect("resolve request scope")
}

#[test]
fn disabled_config_records_nothing() {
    use crate::control::security::metering::quota::{QuotaDefinition, QuotaEnforcement};
    use crate::control::security::scope::grant::ScopeGrantParams;

    let (state, _dir) = test_state();
    assert!(!state.metering_config.enabled, "default config is disabled");
    let identity = regular_identity(1);
    state
        .scope_defs
        .define(
            "pro:all",
            vec![("read".into(), "widgets".into())],
            vec![],
            "admin",
        )
        .expect("define scope");
    state
        .scope_grants
        .grant(ScopeGrantParams {
            scope_name: "pro:all",
            grantee_type: "user",
            grantee_id: "1",
            granted_by: "admin",
            expires_at: 0,
            grace_period_secs: 0,
            on_expire_action: "",
            conditions: Vec::new(),
        })
        .expect("grant scope");
    state
        .quota_manager
        .define_quota(QuotaDefinition {
            scope_name: "pro:all".into(),
            max_tokens: 1000,
            period_secs: 86400,
            enforcement: QuotaEnforcement::Hard,
            warning_threshold: 0.8,
        })
        .expect("define quota in test");
    let scope = scope_for(&identity, &state);

    meter_dispatch(
        &state,
        &scope,
        &PlanMeteringInfo::extract(&kv_get_plan()),
        Some(3),
    );

    assert_eq!(state.usage_counter.total_tokens(), 0);
    assert_eq!(
        state
            .quota_manager
            .get_status("pro:all", "1", 0)
            .expect("quota defined")
            .used_tokens,
        0,
        "metering disabled must not charge quota either"
    );
}

#[test]
fn internal_service_identity_is_never_metered() {
    let (mut state, _dir) = test_state();
    enable_metering(&mut state);
    let identity = internal_service_identity(2);
    let scope = scope_for(&identity, &state);

    meter_dispatch(
        &state,
        &scope,
        &PlanMeteringInfo::extract(&kv_get_plan()),
        Some(3),
    );

    assert_eq!(state.usage_counter.total_tokens(), 0);
}

#[test]
fn plan_with_no_collection_is_not_metered() {
    let (mut state, _dir) = test_state();
    enable_metering(&mut state);
    let identity = regular_identity(3);
    let scope = scope_for(&identity, &state);

    meter_dispatch(
        &state,
        &scope,
        &PlanMeteringInfo::extract(&no_collection_plan()),
        None,
    );

    assert_eq!(state.usage_counter.total_tokens(), 0);
}

#[test]
fn enabled_plan_records_exactly_one_event_with_correct_fields() {
    let (mut state, _dir) = test_state();
    enable_metering(&mut state);
    let identity = regular_identity(4);
    let scope = scope_for(&identity, &state);

    meter_dispatch(
        &state,
        &scope,
        &PlanMeteringInfo::extract(&kv_get_plan()),
        Some(3),
    );

    let events = state.usage_counter.drain();
    assert_eq!(events.len(), 1);
    let event = &events[0];
    assert_eq!(event.collection, "widgets");
    assert_eq!(event.engine, "kv");
    assert_eq!(event.operation, "kv_scan");
    let expected_cost = state
        .metering_config
        .operation_costs
        .get("kv_scan")
        .copied()
        .unwrap_or(1);
    assert_eq!(event.tokens, expected_cost * 3);
}

/// A metered dispatch by an identity holding a covering scope with a quota
/// defined must charge it the same `tokens` value `UsageCounter::record` gets.
#[test]
fn metered_dispatch_charges_quota_for_covering_held_scope() {
    use crate::control::security::metering::quota::{QuotaDefinition, QuotaEnforcement};
    use crate::control::security::scope::grant::ScopeGrantParams;

    let (mut state, _dir) = test_state();
    enable_metering(&mut state);
    let identity = regular_identity(20);
    state
        .scope_defs
        .define(
            "pro:all",
            vec![("read".into(), "widgets".into())],
            vec![],
            "admin",
        )
        .expect("define scope");
    state
        .scope_grants
        .grant(ScopeGrantParams {
            scope_name: "pro:all",
            grantee_type: "user",
            grantee_id: "20",
            granted_by: "admin",
            expires_at: 0,
            grace_period_secs: 0,
            on_expire_action: "",
            conditions: Vec::new(),
        })
        .expect("grant scope");
    state
        .quota_manager
        .define_quota(QuotaDefinition {
            scope_name: "pro:all".into(),
            max_tokens: 1000,
            period_secs: 86400,
            enforcement: QuotaEnforcement::Hard,
            warning_threshold: 0.8,
        })
        .expect("define quota in test");
    let scope = scope_for(&identity, &state);

    meter_dispatch(
        &state,
        &scope,
        &PlanMeteringInfo::extract(&kv_get_plan()),
        Some(3),
    );

    let expected_cost = state
        .metering_config
        .operation_costs
        .get("kv_scan")
        .copied()
        .unwrap_or(1)
        * 3;
    let status = state
        .quota_manager
        .get_status("pro:all", "20", 0)
        .expect("quota defined for held scope");
    assert_eq!(status.used_tokens, expected_cost);
}

/// A held scope whose grants do not cover the request's `(permission,
/// collection)` must not be charged.
#[test]
fn held_scope_not_covering_request_is_not_charged() {
    use crate::control::security::metering::quota::{QuotaDefinition, QuotaEnforcement};
    use crate::control::security::scope::grant::ScopeGrantParams;

    let (mut state, _dir) = test_state();
    enable_metering(&mut state);
    let identity = regular_identity(21);
    // Held scope grants vector search only — doesn't cover a KV `Get` on "widgets".
    state
        .scope_defs
        .define(
            "vector:heavy",
            vec![("read".into(), "embeddings".into())],
            vec![],
            "admin",
        )
        .expect("define scope");
    state
        .scope_grants
        .grant(ScopeGrantParams {
            scope_name: "vector:heavy",
            grantee_type: "user",
            grantee_id: "21",
            granted_by: "admin",
            expires_at: 0,
            grace_period_secs: 0,
            on_expire_action: "",
            conditions: Vec::new(),
        })
        .expect("grant scope");
    state
        .quota_manager
        .define_quota(QuotaDefinition {
            scope_name: "vector:heavy".into(),
            max_tokens: 1000,
            period_secs: 86400,
            enforcement: QuotaEnforcement::Hard,
            warning_threshold: 0.8,
        })
        .expect("define quota in test");
    let scope = scope_for(&identity, &state);

    meter_dispatch(
        &state,
        &scope,
        &PlanMeteringInfo::extract(&kv_get_plan()),
        Some(3),
    );

    let status = state
        .quota_manager
        .get_status("vector:heavy", "21", 0)
        .expect("quota defined for held scope");
    assert_eq!(
        status.used_tokens, 0,
        "a held scope that does not cover the request must not be charged"
    );
}

/// A wildcard `"*"` collection grant covers every collection — the same
/// convention `CREATE CHANGE STREAM ... ON *` and retention-policy DDL
/// already use elsewhere in the codebase.
#[test]
fn wildcard_collection_grant_is_charged() {
    use crate::control::security::metering::quota::{QuotaDefinition, QuotaEnforcement};
    use crate::control::security::scope::grant::ScopeGrantParams;

    let (mut state, _dir) = test_state();
    enable_metering(&mut state);
    let identity = regular_identity(22);
    state
        .scope_defs
        .define(
            "all:read",
            vec![("read".into(), "*".into())],
            vec![],
            "admin",
        )
        .expect("define scope");
    state
        .scope_grants
        .grant(ScopeGrantParams {
            scope_name: "all:read",
            grantee_type: "user",
            grantee_id: "22",
            granted_by: "admin",
            expires_at: 0,
            grace_period_secs: 0,
            on_expire_action: "",
            conditions: Vec::new(),
        })
        .expect("grant scope");
    state
        .quota_manager
        .define_quota(QuotaDefinition {
            scope_name: "all:read".into(),
            max_tokens: 1000,
            period_secs: 86400,
            enforcement: QuotaEnforcement::Hard,
            warning_threshold: 0.8,
        })
        .expect("define quota in test");
    let scope = scope_for(&identity, &state);

    meter_dispatch(
        &state,
        &scope,
        &PlanMeteringInfo::extract(&kv_get_plan()),
        Some(3),
    );

    let status = state
        .quota_manager
        .get_status("all:read", "22", 0)
        .expect("quota defined for held scope");
    assert!(
        status.used_tokens > 0,
        "a wildcard collection grant must cover any collection"
    );
}

/// Two held scopes both covering the request are both charged the full
/// amount, independently — a data cap and a feature cap are separate
/// meters on the same billable event, not a single charge to dedupe.
#[test]
fn two_covering_scopes_are_both_charged_in_full() {
    use crate::control::security::metering::quota::{QuotaDefinition, QuotaEnforcement};
    use crate::control::security::scope::grant::ScopeGrantParams;

    let (mut state, _dir) = test_state();
    enable_metering(&mut state);
    let identity = regular_identity(23);
    for scope_name in ["data:cap", "feature:cap"] {
        state
            .scope_defs
            .define(
                scope_name,
                vec![("read".into(), "widgets".into())],
                vec![],
                "admin",
            )
            .expect("define scope");
        state
            .scope_grants
            .grant(ScopeGrantParams {
                scope_name,
                grantee_type: "user",
                grantee_id: "23",
                granted_by: "admin",
                expires_at: 0,
                grace_period_secs: 0,
                on_expire_action: "",
                conditions: Vec::new(),
            })
            .expect("grant scope");
        state
            .quota_manager
            .define_quota(QuotaDefinition {
                scope_name: scope_name.into(),
                max_tokens: 1000,
                period_secs: 86400,
                enforcement: QuotaEnforcement::Hard,
                warning_threshold: 0.8,
            })
            .expect("define quota in test");
    }
    let scope = scope_for(&identity, &state);

    meter_dispatch(
        &state,
        &scope,
        &PlanMeteringInfo::extract(&kv_get_plan()),
        Some(3),
    );

    let expected_cost = state
        .metering_config
        .operation_costs
        .get("kv_scan")
        .copied()
        .unwrap_or(1)
        * 3;
    for scope_name in ["data:cap", "feature:cap"] {
        let status = state
            .quota_manager
            .get_status(scope_name, "23", 0)
            .expect("quota defined for held scope");
        assert_eq!(
            status.used_tokens, expected_cost,
            "scope '{scope_name}' must be charged the full amount independently"
        );
    }
}

/// No held scope covers the request → nothing is charged. This is the
/// correct outcome, not a gap: an identity with no entitlement for this
/// `(permission, collection)` pair has no meter to debit.
#[test]
fn no_covering_scope_charges_nothing() {
    use crate::control::security::metering::quota::{QuotaDefinition, QuotaEnforcement};
    use crate::control::security::scope::grant::ScopeGrantParams;

    let (mut state, _dir) = test_state();
    enable_metering(&mut state);
    let identity = regular_identity(24);
    // Held scope covers WRITE, not the READ this KV `Get` requires.
    state
        .scope_defs
        .define(
            "write:only",
            vec![("write".into(), "widgets".into())],
            vec![],
            "admin",
        )
        .expect("define scope");
    state
        .scope_grants
        .grant(ScopeGrantParams {
            scope_name: "write:only",
            grantee_type: "user",
            grantee_id: "24",
            granted_by: "admin",
            expires_at: 0,
            grace_period_secs: 0,
            on_expire_action: "",
            conditions: Vec::new(),
        })
        .expect("grant scope");
    state
        .quota_manager
        .define_quota(QuotaDefinition {
            scope_name: "write:only".into(),
            max_tokens: 1000,
            period_secs: 86400,
            enforcement: QuotaEnforcement::Hard,
            warning_threshold: 0.8,
        })
        .expect("define quota in test");
    let scope = scope_for(&identity, &state);

    meter_dispatch(
        &state,
        &scope,
        &PlanMeteringInfo::extract(&kv_get_plan()),
        Some(3),
    );

    let status = state
        .quota_manager
        .get_status("write:only", "24", 0)
        .expect("quota defined for held scope");
    assert_eq!(status.used_tokens, 0);
}

#[test]
fn none_and_zero_rows_both_charge_at_least_one_unit() {
    let (mut state, _dir) = test_state();
    enable_metering(&mut state);
    let identity = regular_identity(5);
    let scope = scope_for(&identity, &state);

    meter_dispatch(
        &state,
        &scope,
        &PlanMeteringInfo::extract(&kv_get_plan()),
        None,
    );
    let events_none = state.usage_counter.drain();
    assert_eq!(events_none.len(), 1);
    assert!(events_none[0].tokens >= 1);

    meter_dispatch(
        &state,
        &scope,
        &PlanMeteringInfo::extract(&kv_get_plan()),
        Some(0),
    );
    let events_zero = state.usage_counter.drain();
    assert_eq!(events_zero.len(), 1);
    assert!(events_zero[0].tokens >= 1);
}

/// `operation_for_plan` moved here from `shared::ddl::user_dispatch` —
/// this pins its existing behavior for the operation strings that
/// module's rate-limiter classification depends on.
#[test]
fn operation_for_plan_matches_expected_vocabulary() {
    assert_eq!(operation_for_plan(&kv_get_plan()), "kv_scan");
    assert_eq!(
        operation_for_plan(&no_collection_plan()),
        "sql",
        "Meta ops with no cost-table counterpart fall back to \"sql\""
    );
}

#[test]
fn detached_guard_disabled_config_records_nothing() {
    let (state, _dir) = test_state();
    let identity = regular_identity(6);
    let scope = scope_for(&identity, &state);

    let guard = DetachedMeterGuard::new(&state, &scope, &PlanMeteringInfo::extract(&kv_get_plan()));
    assert!(guard.is_none(), "disabled config must not build a guard");
    assert_eq!(state.usage_counter.total_tokens(), 0);
}

/// A stream that drops early (disconnect, error) still bills exactly what
/// it wrote, not zero and not a full scan — the case that matters when
/// `async_stream::stream!`'s generator future drops.
#[test]
fn detached_guard_bills_rows_written_before_early_drop() {
    let (mut state, _dir) = test_state();
    enable_metering(&mut state);
    let identity = regular_identity(7);
    let scope = scope_for(&identity, &state);

    {
        let mut guard =
            DetachedMeterGuard::new(&state, &scope, &PlanMeteringInfo::extract(&kv_get_plan()))
                .expect("metering enabled, collection present");
        guard.add_rows(3);
        guard.add_rows(4);
        // Dropped mid-stream, simulating an early client disconnect after 7 rows.
    }

    let events = state.usage_counter.drain();
    assert_eq!(events.len(), 1, "exactly one event, recorded on drop");
    assert_eq!(events[0].collection, "widgets");
    assert_eq!(events[0].engine, "kv");
    let expected_cost = state
        .metering_config
        .operation_costs
        .get("kv_scan")
        .copied()
        .unwrap_or(1);
    assert_eq!(events[0].tokens, expected_cost * 7);
}

#[test]
fn detached_guard_charges_one_unit_when_no_rows_were_ever_written() {
    let (mut state, _dir) = test_state();
    enable_metering(&mut state);
    let identity = regular_identity(8);
    let scope = scope_for(&identity, &state);

    drop(
        DetachedMeterGuard::new(&state, &scope, &PlanMeteringInfo::extract(&kv_get_plan()))
            .expect("metering enabled, collection present"),
    );

    let events = state.usage_counter.drain();
    assert_eq!(events.len(), 1);
    assert!(events[0].tokens >= 1);
}

fn fake_response(status: Status) -> Response {
    Response {
        request_id: crate::types::RequestId::new(0),
        status,
        attempt: 0,
        partial: false,
        payload: crate::bridge::envelope::Payload::empty(),
        watermark_lsn: crate::types::Lsn::new(0),
        error_code: None,
        stage_vote: None,
        read_vshards: crate::types::ReadShards::new(),
        write_set: Vec::new(),
        read_surrogates: None,
    }
}

/// A staged in-transaction write's overlay dispatch succeeded — this is
/// the real engine work `staging_gate::stage_write` performs, so it must
/// be billed regardless of what COMMIT later does with it.
#[test]
fn staged_write_records_on_ok_response() {
    let (mut state, _dir) = test_state();
    enable_metering(&mut state);
    let identity = regular_identity(9);
    let scope = scope_for(&identity, &state);

    meter_staged_write(&state, &scope, &kv_get_plan(), &fake_response(Status::Ok));

    let events = state.usage_counter.drain();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].collection, "widgets");
    assert_eq!(events[0].engine, "kv");
}

/// A staged write's overlay dispatch was rejected (a statement-time
/// constraint violation) — nothing durable happened, so nothing is
/// billed.
#[test]
fn staged_write_records_nothing_on_error_response() {
    let (mut state, _dir) = test_state();
    enable_metering(&mut state);
    let identity = regular_identity(10);
    let scope = scope_for(&identity, &state);

    meter_staged_write(
        &state,
        &scope,
        &kv_get_plan(),
        &fake_response(Status::Error),
    );

    assert_eq!(state.usage_counter.total_tokens(), 0);
}

#[test]
fn staged_write_records_nothing_when_metering_disabled() {
    let (state, _dir) = test_state();
    assert!(!state.metering_config.enabled, "default config is disabled");
    let identity = regular_identity(11);
    let scope = scope_for(&identity, &state);

    meter_staged_write(&state, &scope, &kv_get_plan(), &fake_response(Status::Ok));

    assert_eq!(state.usage_counter.total_tokens(), 0);
}

/// Pins that the call records unconditionally — the success gate lives in
/// the caller, `session::commit::run_commit`.
#[test]
fn buffered_write_records_when_called() {
    let (mut state, _dir) = test_state();
    enable_metering(&mut state);
    let identity = regular_identity(12);
    let scope = scope_for(&identity, &state);

    meter_buffered_write(&state, &scope, &kv_get_plan());

    let events = state.usage_counter.drain();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].collection, "widgets");
    assert_eq!(events[0].engine, "kv");
}

#[test]
fn buffered_write_records_nothing_when_metering_disabled() {
    let (state, _dir) = test_state();
    assert!(!state.metering_config.enabled, "default config is disabled");
    let identity = regular_identity(13);
    let scope = scope_for(&identity, &state);

    meter_buffered_write(&state, &scope, &kv_get_plan());

    assert_eq!(state.usage_counter.total_tokens(), 0);
}

/// Pins the ILP-ingest metering shape: `TimeseriesOp::Ingest` extracts its
/// `collection` and maps to the `timeseries` engine dimension.
#[test]
fn timeseries_ingest_plan_extracts_collection_and_engine() {
    let plan = PhysicalPlan::Timeseries(nodedb_physical::physical_plan::TimeseriesOp::Ingest {
        collection: nodedb_types::QualifiedCollection::new(DatabaseId::DEFAULT, "cpu"),
        payload: Vec::new(),
        format: "ilp-msgpack".into(),
        wal_lsn: None,
        surrogates: Vec::new(),
        provenance: None,
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
        returning: None,
        rls_filters: Vec::new(),
    });
    let info = PlanMeteringInfo::extract(&plan);
    assert_eq!(info.collections, vec!["cpu".to_string()]);
    assert_eq!(engine_tag_str(info.engine), "timeseries");
}

/// Both record sites carry the access of the plan, not one derived from the
/// operation name: the two plans share an engine.
#[test]
fn every_record_site_carries_the_plan_access() {
    use crate::control::security::metering::access::UsageAccess;

    let (mut state, _dir) = test_state();
    enable_metering(&mut state);
    let identity = regular_identity(1);
    let scope = scope_for(&identity, &state);
    let truncate = PhysicalPlan::Kv(KvOp::Truncate {
        collection: nodedb_types::QualifiedCollection::new(DatabaseId::DEFAULT, "widgets"),
        restart_identity: false,
    });

    for (plan, access) in [
        (kv_get_plan(), UsageAccess::Read),
        (truncate, UsageAccess::Write),
    ] {
        let info = PlanMeteringInfo::extract(&plan);
        meter_dispatch(&state, &scope, &info, Some(1));
        let recorded: Vec<UsageAccess> = state
            .usage_counter
            .drain()
            .iter()
            .map(|event| event.access)
            .collect();
        assert_eq!(recorded, vec![access], "meter_dispatch");

        drop(DetachedMeterGuard::new(&state, &scope, &info).expect("metering is on"));
        let recorded: Vec<UsageAccess> = state
            .usage_counter
            .drain()
            .iter()
            .map(|event| event.access)
            .collect();
        assert_eq!(recorded, vec![access], "DetachedMeterGuard");
    }
}
