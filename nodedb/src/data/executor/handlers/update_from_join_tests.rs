use nodedb_physical::physical_plan::{ReturningColumns, ReturningItem, ReturningSpec};

use crate::bridge::envelope::Status;
use crate::data::executor::core_loop::tests::{make_core_with_dir, make_default_task};
use crate::data::executor::response_codec::ReturningRowsReply;

use super::UpdateFromJoinParams;

#[test]
fn empty_source_with_returning_answers_empty_rows_payload() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req, _resp) = make_core_with_dir(dir.path());
    let task = make_default_task();
    let returning = ReturningSpec {
        columns: ReturningColumns::Named(vec![
            ReturningItem::Column {
                name: "id".into(),
                alias: None,
            },
            ReturningItem::Column {
                name: "n".into(),
                alias: None,
            },
        ]),
        precommit: None,
    };
    let resp = core.execute_update_from_join(
        &task,
        1,
        UpdateFromJoinParams {
            target_collection: "tgt",
            source_label: "src",
            source_alias: "src",
            target_join_col: "id",
            source_join_col: "id",
            updates: &[],
            target_filter_bytes: &[],
            returning: Some(&returning),
            resolve_only: false,
            source_rows: &[],
            rls_filters: &[],
            rls_write_check: &nodedb_types::RlsWriteCheck::NoPolicyApplies,
            resolved_sum_targets: &[],
            declared_primary_key: None,
            target_cut: Default::default(),
        },
    );
    assert_eq!(resp.status, Status::Ok, "{resp:?}");
    let decoded: ReturningRowsReply =
        zerompk::from_msgpack(resp.payload.as_bytes()).expect("RowsPayload");
    assert_eq!(decoded.columns, ["id", "n"]);
    assert!(decoded.rows.is_empty());

    let plain = core.execute_update_from_join(
        &task,
        1,
        UpdateFromJoinParams {
            target_collection: "tgt",
            source_label: "src",
            source_join_col: "id",
            source_alias: "src",
            target_join_col: "id",
            updates: &[],
            target_filter_bytes: &[],
            returning: None,
            resolve_only: false,
            source_rows: &[],
            rls_filters: &[],
            rls_write_check: &nodedb_types::RlsWriteCheck::NoPolicyApplies,
            resolved_sum_targets: &[],
            declared_primary_key: None,
            target_cut: Default::default(),
        },
    );
    assert_eq!(plain.status, Status::Ok, "{plain:?}");
    let affected: std::collections::HashMap<String, i64> =
        zerompk::from_msgpack(plain.payload.as_bytes()).expect("affected map");
    assert_eq!(affected.get("affected"), Some(&0));
}
