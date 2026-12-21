use std::sync::Arc;

use nodedb_mem::EngineId;

use super::super::fixtures::{make_core, make_governor_at, make_task};
use crate::bridge::envelope::ErrorCode;
use crate::control::metrics::SystemMetrics;

#[test]
fn normal_pressure_allows() {
    let (mut core, _tx, _rx, _dir) = make_core();
    core.governor = make_governor_at(EngineId::Vector, 0);
    assert!(
        core.check_engine_pressure(&make_task(), EngineId::Vector)
            .is_none()
    );
}

#[test]
fn warning_pressure_allows() {
    let (mut core, _tx, _rx, _dir) = make_core();
    core.governor = make_governor_at(EngineId::Vector, 75);
    assert!(
        core.check_engine_pressure(&make_task(), EngineId::Vector)
            .is_none()
    );
}

#[test]
fn critical_pressure_allows_and_increments_metric() {
    let (mut core, _tx, _rx, _dir) = make_core();
    let metrics = Arc::new(SystemMetrics::new());
    core.set_metrics(metrics.clone());
    core.governor = make_governor_at(EngineId::Vector, 88);

    assert!(
        core.check_engine_pressure(&make_task(), EngineId::Vector)
            .is_none(),
        "Critical must allow the write"
    );
    let m = metrics
        .backpressure_critical_by_engine
        .read()
        .unwrap_or_else(|p| p.into_inner());
    assert_eq!(m.get("vector").copied().unwrap_or(0), 1);
}

#[test]
fn emergency_pressure_rejects_and_increments_metric() {
    let (mut core, _tx, _rx, _dir) = make_core();
    let metrics = Arc::new(SystemMetrics::new());
    core.set_metrics(metrics.clone());
    core.governor = make_governor_at(EngineId::Vector, 97);

    let result = core.check_engine_pressure(&make_task(), EngineId::Vector);
    assert_eq!(
        result.expect("Emergency must reject").error_code.as_deref(),
        Some(&ErrorCode::Backpressure {
            engine: "vector".into(),
        })
    );
    let m = metrics
        .backpressure_emergency_by_engine
        .read()
        .unwrap_or_else(|p| p.into_inner());
    assert_eq!(m.get("vector").copied().unwrap_or(0), 1);
}

#[test]
fn tenant_over_budget_rejects_only_that_tenant() {
    let (mut core, _tx, _rx, _dir) = make_core();
    let gov = make_governor_at(EngineId::Kv, 0);
    gov.set_tenant_budget(
        nodedb_types::DatabaseId::DEFAULT,
        nodedb_types::TenantId::new(1),
        100,
    );
    let _tok = gov
        .try_reserve(
            nodedb_types::DatabaseId::DEFAULT,
            nodedb_types::TenantId::new(1),
            EngineId::Kv,
            100,
        )
        .expect("fill tenant 1 quota");
    core.governor = gov;

    let t1_task = make_task();
    let result = core.check_engine_pressure(&t1_task, EngineId::Kv);
    assert_eq!(
        result
            .expect("tenant 1 over budget must reject")
            .error_code
            .as_deref(),
        Some(&ErrorCode::Backpressure {
            engine: "kv".into(),
        })
    );

    let mut t2_task = make_task();
    t2_task.request.tenant_id = nodedb_types::TenantId::new(2);
    assert!(
        core.check_engine_pressure(&t2_task, EngineId::Kv).is_none(),
        "tenant 2 must not be blocked by tenant 1's quota"
    );
}
