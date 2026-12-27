use super::*;
use crate::bridge::envelope::Status;
use crate::data::executor::core_loop::tests::{make_core_with_dir, make_default_task};
use crate::data::executor::doc_format;
use crate::engine::document::store::CollectionConfig;
use crate::types::{DatabaseId, TenantId};
use nodedb_physical::physical_plan::PeriodLockConfig;
use nodedb_types::{StorageKey, Surrogate};

const TID: u64 = 1;
const COLLECTION: &str = "journal";

fn seed(core: &mut CoreLoop, database_id: u64, surrogate: u32, row: serde_json::Value) {
    core.sparse
        .put(
            database_id,
            TID,
            COLLECTION,
            &StorageKey::for_surrogate(Surrogate(surrogate)),
            &doc_format::encode_to_msgpack(&row),
            core.bitemporal_ordinal(),
        )
        .expect("seed row");
}

/// A closed period holds one matched row. The refusal code claims
/// nothing applied, so no matched row can be removed, including the rows
/// the lock does not hold.
#[test]
fn a_period_lock_on_any_matched_row_removes_no_row() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req, _resp) = make_core_with_dir(dir.path());
    let task = make_default_task();
    let database_id = task.request.database_id.as_u64();
    let mut config = CollectionConfig::new(COLLECTION);
    config.enforcement.period_lock = Some(PeriodLockConfig {
        period_column: "fiscal_period".into(),
        ref_table: "fiscal_periods".into(),
        ref_pk: "period_key".into(),
        status_column: "status".into(),
        allowed_statuses: vec!["OPEN".into()],
    });
    core.doc_configs.insert(
        (
            DatabaseId::new(database_id),
            TenantId::new(TID),
            COLLECTION.to_string(),
        ),
        config,
    );
    seed(&mut core, database_id, 1, serde_json::json!({"amount": 1}));
    // No reference row resolves this period, so the lock refuses it.
    seed(
        &mut core,
        database_id,
        2,
        serde_json::json!({"amount": 2, "fiscal_period": "2026-01"}),
    );
    seed(&mut core, database_id, 3, serde_json::json!({"amount": 3}));

    let response = core.execute_bulk_delete(
        &task,
        TID,
        BulkDeleteParams {
            collection: COLLECTION,
            filter_bytes: &[],
            returning: None,
            rls_filters: &[],
            rls_write_check: &nodedb_types::RlsWriteCheck::NoPolicyApplies,
            resolved_sum_targets: &[],
            ollp: OllpPrediction {
                surrogates: None,
                edges: None,
            },
            declared_primary_key: None,
        },
        None,
    );

    assert_eq!(response.status, Status::Error);
    assert!(
        matches!(
            response.error_code.as_deref(),
            Some(ErrorCode::PeriodLocked { .. })
        ),
        "got {:?}",
        response.error_code
    );
    for surrogate in [1, 2, 3] {
        let stored = core
            .sparse
            .get(
                database_id,
                TID,
                COLLECTION,
                &StorageKey::for_surrogate(Surrogate(surrogate)),
            )
            .expect("read row");
        assert!(stored.is_some(), "row {surrogate} must remain");
    }
}

fn delete_all(core: &mut CoreLoop, task: &ExecutionTask) -> Response {
    delete_all_of(core, task, COLLECTION)
}

fn delete_all_of(core: &mut CoreLoop, task: &ExecutionTask, collection: &str) -> Response {
    core.execute_bulk_delete(
        task,
        TID,
        BulkDeleteParams {
            collection,
            filter_bytes: &[],
            returning: None,
            rls_filters: &[],
            rls_write_check: &nodedb_types::RlsWriteCheck::NoPolicyApplies,
            resolved_sum_targets: &[],
            ollp: OllpPrediction {
                surrogates: None,
                edges: None,
            },
            declared_primary_key: None,
        },
        None,
    )
}

/// Append-only and legal hold refuse a predicate delete as they refuse a
/// point delete, and no matched row is removed.
#[test]
fn append_only_and_legal_hold_refuse_a_predicate_delete() {
    for legal_hold in [false, true] {
        let dir = tempfile::tempdir().expect("tempdir");
        let (mut core, _req, _resp) = make_core_with_dir(dir.path());
        let task = make_default_task();
        let database_id = task.request.database_id.as_u64();
        let mut config = CollectionConfig::new(COLLECTION);
        if legal_hold {
            config.enforcement.has_legal_hold = true;
        } else {
            config.enforcement.append_only = true;
        }
        core.doc_configs.insert(
            (
                DatabaseId::new(database_id),
                TenantId::new(TID),
                COLLECTION.to_string(),
            ),
            config,
        );
        seed(&mut core, database_id, 1, serde_json::json!({"amount": 1}));
        seed(&mut core, database_id, 2, serde_json::json!({"amount": 2}));

        let response = delete_all(&mut core, &task);

        assert_eq!(response.status, Status::Error);
        let expected = if legal_hold {
            matches!(
                response.error_code.as_deref(),
                Some(ErrorCode::LegalHoldActive { .. })
            )
        } else {
            matches!(
                response.error_code.as_deref(),
                Some(ErrorCode::AppendOnlyViolation { .. })
            )
        };
        assert!(expected, "got {:?}", response.error_code);
        for surrogate in [1, 2] {
            let stored = core
                .sparse
                .get(
                    database_id,
                    TID,
                    COLLECTION,
                    &StorageKey::for_surrogate(Surrogate(surrogate)),
                )
                .expect("read row");
            assert!(stored.is_some(), "row {surrogate} must remain");
        }
    }
}

/// A row commit whose outcome is unknown stops the core, as a point delete's does.
#[cfg(feature = "failpoints")]
#[test]
fn a_failed_bulk_delete_commit_stops_the_core() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req, _resp) = make_core_with_dir(dir.path());
    let task = make_default_task();
    let database_id = task.request.database_id.as_u64();
    seed(&mut core, database_id, 1, serde_json::json!({"amount": 1}));
    let _fail = crate::fail_point::FailGuard::fail("bulk_delete::commit", "injected");
    assert_eq!(delete_all(&mut core, &task).status, Status::Error);
    assert!(core.is_fail_stopped(), "the core kept serving");
}

/// The write note of a collection another database owns fails after the first
/// row is committed. The row stays removed, so no cached aggregate may still
/// count it.
#[test]
fn a_partly_refused_bulk_delete_drops_the_cached_aggregates() {
    const FOREIGN: &str = "db_999/rows";
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req, _resp) = make_core_with_dir(dir.path());
    let task = crate::data::executor::core_loop::tests::wal_task(9);
    let database_id = task.request.database_id.as_u64();
    let rows = [1, 2].map(|row| StorageKey::for_surrogate(Surrogate(row)));
    for row in &rows {
        let body = doc_format::encode_to_msgpack(&serde_json::json!({ "n": 1 }));
        let ordinal = core.bitemporal_ordinal();
        core.sparse
            .put(database_id, TID, FOREIGN, row, &body, ordinal)
            .expect("seed row");
    }
    core.aggregate_cache.insert(
        (
            DatabaseId::DEFAULT,
            TenantId::new(TID),
            format!("{FOREIGN}\0count(*)"),
        ),
        crate::data::executor::handlers::aggregate::AggregateCacheEntry {
            kv_epoch: 0,
            payload: vec![2],
        },
    );

    let response = delete_all_of(&mut core, &task, FOREIGN);

    assert_eq!(response.status, Status::Error);
    let left = rows
        .iter()
        .filter(|row| {
            core.sparse
                .get(database_id, TID, FOREIGN, row)
                .expect("read row")
                .is_some()
        })
        .count();
    assert_eq!(left, 1, "one row is removed before the refusal");
    assert!(core.aggregate_cache.is_empty());
}
