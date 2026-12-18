// SPDX-License-Identifier: BUSL-1.1

//! Data Plane unit tests for optimistic document CAS (`include_version` and
//! `expected_version`).

use nodedb_types::Surrogate;

use crate::bridge::envelope::Status;
use crate::control::server::shared::sql::staging_predicates::extract_affected_count;
use crate::data::executor::core_loop::tests::{make_core, make_default_task};
use crate::data::executor::doc_format;
use crate::data::executor::handlers::point::delete::PointDeleteExec;
use crate::data::executor::handlers::point::get::PointGetParams;
use crate::data::executor::handlers::point::put::PointPutExec;
use crate::data::executor::response_codec::decode_versioned_point_get;

const COLL: &str = "passkeys";

fn doc_bytes(counter: i64) -> Vec<u8> {
    doc_format::encode_to_msgpack(&serde_json::json!({
        "sign_count": counter,
    }))
}

#[test]
fn point_get_versioned_and_put_if_version_enforces_cas_and_prevents_resurrection() {
    let (mut core, _req_tx, _resp_rx, _dir) = make_core();
    let task = make_default_task();
    let surrogate = Surrogate::new(7);

    // 0. Put on absent row with expected_version misses cleanly (0 rows, empty write_set).
    let absent_put = core.execute_point_put(
        &task,
        PointPutExec {
            tid: 1,
            collection: COLL,
            document_id: "pk-1",
            surrogate,
            value: &doc_bytes(0),
            returning: None,
            rls_filters: &[],
            rls_write_check: &nodedb_types::RlsWriteCheck::NoPolicyApplies,
            resolved_sum_targets: &[],
            valid_time: Default::default(),
            expected_version: Some(1),
        },
    );
    assert_eq!(absent_put.status, Status::Ok);
    assert_eq!(extract_affected_count(&absent_put.payload), Some(0));
    assert!(absent_put.write_set.is_empty());

    // 1. Seed document unconditionally, then read version v1.
    let seed = core.execute_point_put(
        &task,
        PointPutExec {
            tid: 1,
            collection: COLL,
            document_id: "pk-1",
            surrogate,
            value: &doc_bytes(1),
            returning: None,
            rls_filters: &[],
            rls_write_check: &nodedb_types::RlsWriteCheck::NoPolicyApplies,
            resolved_sum_targets: &[],
            valid_time: Default::default(),
            expected_version: None,
        },
    );
    assert_eq!(seed.status, Status::Ok);

    let get_v1 = core.execute_point_get(
        &task,
        PointGetParams {
            tid: 1,
            collection: COLL,
            document_id: "pk-1",
            surrogate: Some(surrogate),
            rls_filters: &[],
            system_as_of: None,
            valid_at_ms: None,
            merge_overlay: false,
            include_version: true,
        },
    );
    assert_eq!(get_v1.status, Status::Ok);
    let (v1, body1) = decode_versioned_point_get(&get_v1.payload).expect("versioned payload");
    assert!(v1 > 0);
    assert_eq!(
        doc_format::decode_document(&body1).unwrap()["sign_count"],
        1
    );

    // 2. CAS with matching v1 succeeds and advances version to v2 > v1.
    let cas_ok = core.execute_point_put(
        &task,
        PointPutExec {
            tid: 1,
            collection: COLL,
            document_id: "pk-1",
            surrogate,
            value: &doc_bytes(2),
            returning: None,
            rls_filters: &[],
            rls_write_check: &nodedb_types::RlsWriteCheck::NoPolicyApplies,
            resolved_sum_targets: &[],
            valid_time: Default::default(),
            expected_version: Some(v1),
        },
    );
    assert_eq!(cas_ok.status, Status::Ok);
    assert_eq!(extract_affected_count(&cas_ok.payload), Some(1));
    assert_eq!(cas_ok.write_set.len(), 1);

    let get_v2 = core.execute_point_get(
        &task,
        PointGetParams {
            tid: 1,
            collection: COLL,
            document_id: "pk-1",
            surrogate: Some(surrogate),
            rls_filters: &[],
            system_as_of: None,
            valid_at_ms: None,
            merge_overlay: false,
            include_version: true,
        },
    );
    let (v2, body2) = decode_versioned_point_get(&get_v2.payload).expect("versioned payload");
    assert!(v2 > v1, "version must advance: v1={v1}, v2={v2}");
    assert_eq!(
        doc_format::decode_document(&body2).unwrap()["sign_count"],
        2
    );

    // 3. CAS with stale v1 fails cleanly (0 rows, empty write_set, doc untouched).
    let cas_stale = core.execute_point_put(
        &task,
        PointPutExec {
            tid: 1,
            collection: COLL,
            document_id: "pk-1",
            surrogate,
            value: &doc_bytes(99),
            returning: None,
            rls_filters: &[],
            rls_write_check: &nodedb_types::RlsWriteCheck::NoPolicyApplies,
            resolved_sum_targets: &[],
            valid_time: Default::default(),
            expected_version: Some(v1),
        },
    );
    assert_eq!(cas_stale.status, Status::Ok);
    assert_eq!(extract_affected_count(&cas_stale.payload), Some(0));
    assert!(cas_stale.write_set.is_empty());

    // 4. Delete then CAS with v2 must fail (no resurrection).
    let del = core.execute_point_delete(
        &task,
        PointDeleteExec {
            tid: 1,
            collection: COLL,
            document_id: "pk-1",
            surrogate: Some(surrogate),
            returning: None,
            rls_filters: &[],
            rls_write_check: &nodedb_types::RlsWriteCheck::NoPolicyApplies,
            resolved_sum_targets: &[],
        },
    );
    assert_eq!(del.status, Status::Ok);

    let cas_after_del = core.execute_point_put(
        &task,
        PointPutExec {
            tid: 1,
            collection: COLL,
            document_id: "pk-1",
            surrogate,
            value: &doc_bytes(100),
            returning: None,
            rls_filters: &[],
            rls_write_check: &nodedb_types::RlsWriteCheck::NoPolicyApplies,
            resolved_sum_targets: &[],
            valid_time: Default::default(),
            expected_version: Some(v2),
        },
    );
    assert_eq!(cas_after_del.status, Status::Ok);
    assert_eq!(extract_affected_count(&cas_after_del.payload), Some(0));
    assert!(cas_after_del.write_set.is_empty());

    let get_after_del = core.execute_point_get(
        &task,
        PointGetParams {
            tid: 1,
            collection: COLL,
            document_id: "pk-1",
            surrogate: Some(surrogate),
            rls_filters: &[],
            system_as_of: None,
            valid_at_ms: None,
            merge_overlay: false,
            include_version: true,
        },
    );
    assert!(
        get_after_del.payload.is_empty(),
        "deleted row must stay absent"
    );
}
