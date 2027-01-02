// SPDX-License-Identifier: BUSL-1.1

use nodedb_columnar::MutationEngine;
use nodedb_types::columnar::{ColumnDef, ColumnType};
use nodedb_types::value::Value;
use nodedb_types::{DatabaseId, Surrogate};

use super::*;
use crate::data::executor::core_loop::tests::{make_core_with_dir, make_default_task};
use crate::data::executor::handlers::columnar_row_key::columnar_spatial_doc_id;
use crate::types::TenantId;

const COLL: &str = "geo";

/// A columnar collection with rows `a` and `b`, which carry one surrogate.
fn install_rows(core: &mut CoreLoop) {
    let schema = ColumnarSchema::new(vec![
        ColumnDef::required("id", ColumnType::String).with_primary_key(),
        ColumnDef::nullable("n", ColumnType::Int64),
    ])
    .expect("schema");
    let mut engine = MutationEngine::new(COLL.to_string(), schema);
    for (id, n) in [("a", 1), ("b", 2)] {
        engine
            .insert_with_surrogate(
                &[Value::String(id.into()), Value::Integer(n)],
                Surrogate::new(7),
                1,
            )
            .expect("insert");
    }
    core.columnar_engines.insert(
        (DatabaseId::DEFAULT, TenantId::new(1), COLL.to_string()),
        engine,
    );
}

fn pk(id: &str) -> Vec<u8> {
    nodedb_columnar::pk_index::encode_pk(&Value::String(id.into()))
}

fn candidate(core: &CoreLoop, doc_id: &str) -> Option<SpatialRow> {
    let read = CandidateRead {
        database_id: DatabaseId::DEFAULT.as_u64(),
        tid: 1,
        collection: COLL,
        at: None,
    };
    core.spatial_candidate_row(read, doc_id).expect("candidate")
}

/// The `n` cell of a row's msgpack map.
fn n_of(row: &SpatialRow) -> Option<Value> {
    match crate::data::executor::doc_format::decode_document_value(&row.body).expect("row body") {
        Value::Object(fields) => fields.get("n").cloned(),
        other => panic!("not a map: {other:?}"),
    }
}

#[test]
fn a_candidate_reads_the_row_of_its_primary_key() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    install_rows(&mut core);
    for (id, n) in [("a", 1), ("b", 2)] {
        let row = candidate(&core, &columnar_spatial_doc_id(&pk(id))).expect("row");
        assert_eq!(row.surrogate, Some(7), "{id}");
        assert_eq!(row.pk, Some(pk(id)), "{id}");
        assert_eq!(n_of(&row), Some(Value::Integer(n)), "{id}");
    }
}

/// An id no row is keyed by names no row: an absent key, and the bare text
/// of a key that is present.
#[test]
fn a_candidate_with_an_unknown_id_is_no_row() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    install_rows(&mut core);
    for doc_id in [columnar_spatial_doc_id(&pk("zz")), "a".to_string()] {
        assert!(candidate(&core, &doc_id).is_none(), "{doc_id}");
    }
}

#[test]
fn a_full_read_past_its_budget_is_refused() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    install_rows(&mut core);
    let deadline = DeadlineCheck::for_task(&make_default_task());
    let read = |budget: usize| {
        core.spatial_scan_rows(SpatialRowRead {
            database_id: DatabaseId::DEFAULT.as_u64(),
            tid: 1,
            collection: COLL,
            budget_bytes: budget,
            at: None,
            overlay_txn: None,
            deadline: &deadline,
        })
    };
    assert_eq!(read(0).expect("no bound").len(), 2);
    let refused = read(1).map(|rows| rows.len());
    assert!(
        matches!(
            refused,
            Err(crate::Error::DataPlane(
                crate::bridge::envelope::ErrorCode::ResourcesExhausted
            ))
        ),
        "{refused:?}"
    );
}
