// SPDX-License-Identifier: BUSL-1.1

use nodedb_physical::physical_plan::{UpdateValue, VectorWriteTargets};
use nodedb_types::fail_point::FailGuard;
use nodedb_types::{RlsWriteCheck, StorageKey, Surrogate, Value};

use crate::bridge::envelope::{Response, Status};
use crate::control::server::dispatch_utils::write_definitely_not_applied;
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::core_loop::tests::{make_core_with_dir, make_default_task};
use crate::data::executor::handlers::vector_direct_delete::VectorDirectDeleteParams;
use crate::data::executor::handlers::vector_direct_test_rows::{
    COLLECTION, FIELD, TID, has_node, insert_owner, seed, seed_owner,
};
use crate::data::executor::handlers::vector_direct_update::VectorDirectUpdateParams;
use crate::types::DatabaseId;

const LATER_ROW: &str = "vector_direct::update_later_row";

/// Whether the refusal cancels the request's log records, so a restart does
/// not bring the refused write back.
fn cancels_its_records(refused: &Response) -> bool {
    refused.write_set.is_empty()
        && refused
            .error_code
            .as_deref()
            .is_some_and(write_definitely_not_applied)
}

fn update(core: &mut CoreLoop, rows: &[Surrogate], new_vector: Option<&[f32]>) -> Status {
    update_answer(core, rows, new_vector).status
}

fn update_answer(core: &mut CoreLoop, rows: &[Surrogate], new_vector: Option<&[f32]>) -> Response {
    let task = make_default_task();
    let targets = VectorWriteTargets::Surrogates(rows.to_vec());
    let patch = vec![(
        "owner".to_string(),
        UpdateValue::Literal(
            nodedb_types::value_to_msgpack(&Value::String("b".into())).expect("encode literal"),
        ),
    )];
    core.execute_vector_direct_update(VectorDirectUpdateParams {
        task: &task,
        tid: TID,
        collection: COLLECTION,
        field: FIELD,
        targets: &targets,
        new_vector,
        payload_patch: &patch,
        quantization: nodedb_types::VectorQuantization::None,
        storage_dtype: nodedb_types::VectorStorageDtype::F32,
        payload_indexes: &[],
        returning: None,
        rls_filters: &[],
        rls_write_check: &RlsWriteCheck::decided_earlier_in_request(),
    })
}

fn owner(core: &CoreLoop, row: Surrogate) -> Option<Value> {
    core.vector_sidecar_row(DatabaseId::DEFAULT.as_u64(), TID, COLLECTION, row)
        .expect("read sidecar")
        .and_then(|stored| stored.fields.get("owner").cloned())
}

fn vector(core: &CoreLoop, row: Surrogate) -> Vec<f32> {
    core.committed_primary_vector(DatabaseId::DEFAULT.as_u64(), TID, COLLECTION, FIELD, row)
        .expect("stored vector")
}

#[test]
fn a_failed_later_row_puts_the_payload_of_earlier_rows_back() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req, _resp) = make_core_with_dir(dir.path());
    let rows = [Surrogate::new(5), Surrogate::new(6)];
    for row in rows {
        seed(&mut core, row);
    }

    {
        let _fail = FailGuard::fail(LATER_ROW, "disk full");
        assert_ne!(update(&mut core, &rows, None), Status::Ok);
    }
    for row in rows {
        assert_eq!(
            owner(&core, row),
            Some(Value::String("a".into())),
            "a failed update leaves row {row:?} as it was"
        );
    }

    assert_eq!(update(&mut core, &rows, None), Status::Ok);
    for row in rows {
        assert_eq!(owner(&core, row), Some(Value::String("b".into())));
    }
}

#[test]
fn a_failed_later_row_puts_the_vector_of_earlier_rows_back() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req, _resp) = make_core_with_dir(dir.path());
    let rows = [Surrogate::new(7), Surrogate::new(8)];
    for row in rows {
        seed(&mut core, row);
    }

    let stored: Vec<Vec<f32>> = rows.iter().map(|row| vector(&core, *row)).collect();

    let _fail = FailGuard::fail(LATER_ROW, "disk full");
    assert_ne!(update(&mut core, &rows, Some(&[0.0, 1.0, 0.0])), Status::Ok);
    for (row, was) in rows.iter().zip(&stored) {
        assert_eq!(&vector(&core, *row), was, "row {row:?} keeps its vector");
        assert_eq!(owner(&core, *row), Some(Value::String("a".into())));
    }
}

/// The newest stored version of `row`'s sidecar.
fn newest_version(core: &CoreLoop, row: Surrogate) -> Option<i64> {
    core.sparse
        .versioned_latest_sys_from(
            DatabaseId::DEFAULT.as_u64(),
            TID,
            COLLECTION,
            &StorageKey::for_surrogate(row),
        )
        .expect("read version")
}

/// A read at a past system time must not find a value no statement
/// committed, so the failed update leaves no version of its own.
#[test]
fn a_failed_later_row_leaves_no_version_of_earlier_rows() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req, _resp) = make_core_with_dir(dir.path());
    let rows = [Surrogate::new(9), Surrogate::new(10)];
    for row in rows {
        seed(&mut core, row);
    }
    let stored = rows.map(|row| newest_version(&core, row));

    let _fail = FailGuard::fail(LATER_ROW, "disk full");
    for new_vector in [None, Some([0.0, 1.0, 0.0])] {
        let new_vector = new_vector.as_ref().map(|vector| vector.as_slice());
        assert_ne!(update(&mut core, &rows, new_vector), Status::Ok);
        assert_eq!(rows.map(|row| newest_version(&core, row)), stored);
    }
}

fn update_returning(core: &mut CoreLoop, rows: &[Surrogate], collection: &str) -> Status {
    let task = crate::data::executor::core_loop::tests::wal_task(9);
    let targets = VectorWriteTargets::Surrogates(rows.to_vec());
    core.execute_vector_direct_update(VectorDirectUpdateParams {
        task: &task,
        tid: TID,
        collection,
        field: FIELD,
        targets: &targets,
        new_vector: Some(&[0.0, 1.0, 0.0]),
        payload_patch: &[],
        quantization: nodedb_types::VectorQuantization::None,
        storage_dtype: nodedb_types::VectorStorageDtype::F32,
        payload_indexes: &[],
        returning: Some(&nodedb_physical::physical_plan::ReturningSpec {
            columns: nodedb_physical::physical_plan::ReturningColumns::Star,
            precommit: None,
        }),
        rls_filters: &[],
        rls_write_check: &RlsWriteCheck::decided_earlier_in_request(),
    })
    .status
}

/// The `RETURNING` answer is built before the update settles, so an answer
/// that fails puts every row back and the core goes on.
#[test]
fn a_failed_returning_answer_puts_every_row_back() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req, _resp) = make_core_with_dir(dir.path());
    let rows = [Surrogate::new(11), Surrogate::new(12)];
    for row in rows {
        seed(&mut core, row);
    }
    let stored = rows.map(|row| vector(&core, row));

    {
        let _fail = FailGuard::fail("vector_direct::update_returning", "read failed");
        assert_ne!(update_returning(&mut core, &rows, COLLECTION), Status::Ok);
    }
    assert_eq!(rows.map(|row| vector(&core, row)), stored);
    assert!(!core.fail_stop.is_stopped());

    assert_eq!(update_returning(&mut core, &rows, COLLECTION), Status::Ok);
    for row in rows {
        assert_ne!(vector(&core, row), stored[0], "row {row:?} is updated");
    }
}

#[test]
fn an_update_that_was_put_back_cancels_its_records() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req, _resp) = make_core_with_dir(dir.path());
    let rows = [Surrogate::new(13), Surrogate::new(14)];
    for row in rows {
        seed(&mut core, row);
    }

    let _fail = FailGuard::fail(LATER_ROW, "disk full");
    let refused = update_answer(&mut core, &rows, None);
    assert!(cancels_its_records(&refused), "{:?}", refused.error_code);
}

fn delete(core: &mut CoreLoop, rows: &[Surrogate]) -> Response {
    let task = crate::data::executor::core_loop::tests::wal_task(9);
    core.execute_vector_direct_delete(VectorDirectDeleteParams {
        task: &task,
        tid: TID,
        collection: COLLECTION,
        field: FIELD,
        targets: &VectorWriteTargets::Surrogates(rows.to_vec()),
        returning: None,
        rls_filters: &[],
        rls_write_check: &RlsWriteCheck::decided_earlier_in_request(),
    })
}

fn truncate(core: &mut CoreLoop, _rows: &[Surrogate]) -> Response {
    let task = crate::data::executor::core_loop::tests::wal_task(9);
    core.execute_vector_direct_truncate(&task, TID, COLLECTION, FIELD)
}

/// Fail `remove` on its second row, then run it whole.
fn check_failed_removal(remove: fn(&mut CoreLoop, &[Surrogate]) -> Response) {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req, _resp) = make_core_with_dir(dir.path());
    let rows = [15, 16, 17].map(Surrogate::new);
    for row in rows {
        seed(&mut core, row);
    }
    let versions = rows.map(|row| newest_version(&core, row));
    let vectors = rows.map(|row| vector(&core, row));

    {
        let _fail = FailGuard::fail("vector_direct::remove_later_row", "disk full");
        let refused = remove(&mut core, &rows);
        assert_ne!(refused.status, Status::Ok);
        assert!(cancels_its_records(&refused), "{:?}", refused.error_code);
    }
    for row in rows {
        assert!(has_node(&core, row), "row {row:?} keeps its node");
        assert_eq!(owner(&core, row), Some(Value::String("a".into())));
    }
    assert_eq!(rows.map(|row| newest_version(&core, row)), versions);
    assert_eq!(rows.map(|row| vector(&core, row)), vectors);
    let index_key =
        CoreLoop::vector_index_key(DatabaseId::DEFAULT.as_u64(), TID, COLLECTION, FIELD);
    assert_eq!(core.vector_collections[&index_key].live_count(), rows.len());

    assert_eq!(remove(&mut core, &rows).status, Status::Ok);
    for row in rows {
        assert!(!has_node(&core, row));
        assert_eq!(owner(&core, row), None);
    }
}

#[test]
fn a_failed_later_delete_puts_the_earlier_rows_back() {
    check_failed_removal(delete);
}

#[test]
fn a_failed_later_truncate_puts_the_earlier_rows_back() {
    check_failed_removal(truncate);
}

/// The full-text footprint of `row`.
fn text(core: &CoreLoop, row: Surrogate) -> Option<crate::engine::sparse::inverted::FtsDocImage> {
    core.inverted
        .document_image(
            DatabaseId::DEFAULT.as_u64(),
            crate::types::TenantId::new(TID),
            COLLECTION,
            row,
        )
        .expect("read text")
}

/// Fail `write` at `point` on its second row. The text of every row must be
/// what it was. Then run it whole: it must change the text.
fn check_text_of_failed_write(point: &str, write: fn(&mut CoreLoop, &[Surrogate]) -> Response) {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req, _resp) = make_core_with_dir(dir.path());
    crate::data::executor::core_loop::tests::declare_text_fields(
        &mut core,
        TID,
        COLLECTION,
        &["owner"],
    );
    let rows = [21, 22, 23].map(Surrogate::new);
    for row in rows {
        seed_owner(&mut core, row, "mango");
    }
    let before = rows.map(|row| text(&core, row));
    assert!(before.iter().all(Option::is_some), "{before:?}");

    {
        let _fail = FailGuard::fail(point, "disk full");
        assert_ne!(write(&mut core, &rows).status, Status::Ok);
    }
    assert_eq!(rows.map(|row| text(&core, row)), before);

    assert_eq!(write(&mut core, &rows).status, Status::Ok);
    for (row, was) in rows.iter().zip(&before) {
        assert_ne!(&text(&core, *row), was, "row {row:?} has new text");
    }
}

#[test]
fn a_failed_later_update_puts_the_text_of_earlier_rows_back() {
    check_text_of_failed_write(LATER_ROW, |core, rows| update_answer(core, rows, None));
}

#[test]
fn a_failed_later_vector_update_puts_the_text_of_earlier_rows_back() {
    check_text_of_failed_write(LATER_ROW, |core, rows| {
        update_answer(core, rows, Some(&[0.0, 1.0, 0.0]))
    });
}

#[test]
fn a_failed_later_delete_puts_the_text_of_earlier_rows_back() {
    check_text_of_failed_write("vector_direct::remove_later_row", delete);
}

#[test]
fn a_failed_later_truncate_puts_the_text_of_earlier_rows_back() {
    check_text_of_failed_write("vector_direct::remove_later_row", truncate);
}

/// A row whose text cannot be written is refused, so it must not be stored.
#[test]
fn a_failed_text_write_leaves_no_new_row() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req, _resp) = make_core_with_dir(dir.path());
    crate::data::executor::core_loop::tests::declare_text_fields(
        &mut core,
        TID,
        COLLECTION,
        &["owner"],
    );
    seed_owner(&mut core, Surrogate::new(31), "mango");
    let row = Surrogate::new(32);

    {
        let _fail = FailGuard::fail("vector_direct::text_write", "disk full");
        let refused = insert_owner(&mut core, row, "papaya");
        assert_ne!(refused.status, Status::Ok);
        assert!(cancels_its_records(&refused), "{:?}", refused.error_code);
    }
    assert!(!has_node(&core, row));
    assert_eq!(owner(&core, row), None);
    assert_eq!(text(&core, row), None);
    assert!(has_node(&core, Surrogate::new(31)));

    assert_eq!(insert_owner(&mut core, row, "papaya").status, Status::Ok);
    assert!(text(&core, row).is_some());
}
