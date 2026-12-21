use nodedb_array::types::ArrayId;
use nodedb_physical::physical_plan::{RestoredArrayCells, RestoredRedo};
use nodedb_types::{DatabaseId, TenantId};

use super::*;

fn restore_batch(collections: Vec<String>, array: &str) -> PhysicalPlan {
    PhysicalPlan::Meta(MetaOp::RestoreRedo(Box::new(RestoredRedo {
        vshard: 1,
        rows_redo: Vec::new(),
        rows: Vec::new(),
        kv_keys: Vec::new(),
        edges: Vec::new(),
        node_labels: Vec::new(),
        arrays: vec![RestoredArrayCells {
            array_id: ArrayId::in_database(TenantId::new(1), DatabaseId::new(4), array),
            redo: Vec::new(),
        }],
        columnar_keys: Vec::new(),
        vector_rows: Vec::new(),
        synced_text: Vec::new(),
        timeseries: Vec::new(),
        collections,
        identities: Vec::new(),
        restore_cut: i64::MAX,
    })))
}

/// A restored array and a same-name collection keep two identities.
#[test]
fn a_restored_array_names_itself_apart_from_a_same_name_collection() {
    let collection = QualifiedCollection::new(DatabaseId::new(4), "grid")
        .as_str()
        .to_owned();
    let names = incarnation_names(&[restore_batch(vec![collection.clone()], "grid")], |_| {
        Vec::new()
    });
    assert_eq!(
        names,
        vec![
            (collection.clone(), IncarnationKind::Collection),
            (collection, IncarnationKind::Array),
        ]
    );
}

/// An array-only batch names no collection.
#[test]
fn an_array_batch_names_only_its_array() {
    let names = incarnation_names(&[restore_batch(Vec::new(), "grid")], |_| {
        vec!["never".to_string()]
    });
    assert_eq!(names.len(), 1);
    assert_eq!(names[0].1, IncarnationKind::Array);
}
