use nodedb_physical::physical_plan::{CrdtWriteVerb, encode_fields_body};
use nodedb_types::{Surrogate, Value};

use super::super::fixtures::coll;
use super::*;

fn upsert(id: &str, fields: &[(&str, i64)], partial: bool) -> StagedCrdtWrite {
    let fields = fields
        .iter()
        .map(|(name, value)| ((*name).to_string(), Value::Integer(*value)))
        .collect();
    let plan = PhysicalPlan::Crdt(CrdtOp::DocUpsert {
        collection: coll("tasks"),
        document_id: id.to_string(),
        fields: encode_fields_body(&fields).expect("fields body encodes"),
        surrogate: Surrogate::new(9),
        partial,
        verb: CrdtWriteVerb::Insert,
        valid_time: Default::default(),
        returning: None,
        rls_filters: Vec::new(),
    });
    StagedCrdtWrite::of_plan(&plan).expect("a CRDT row write")
}

fn delete(id: &str) -> StagedCrdtWrite {
    let plan = PhysicalPlan::Crdt(CrdtOp::DocDelete {
        collection: coll("tasks"),
        document_id: id.to_string(),
        surrogate: Some(Surrogate::new(9)),
        returning: None,
        rls_filters: Vec::new(),
    });
    StagedCrdtWrite::of_plan(&plan).expect("a CRDT row write")
}

fn field(row: &LoroValue, name: &str) -> Option<LoroValue> {
    match row {
        LoroValue::Map(map) => map.get(name).cloned(),
        _ => None,
    }
}

/// A merge after an earlier upsert of the same row keeps the fields the
/// upsert wrote. A write to another row changes nothing.
#[test]
fn a_merge_folds_the_earlier_writes_to_its_row() {
    let earlier = [
        upsert("t1", &[("a", 1), ("b", 2)], false),
        upsert("t2", &[("a", 7)], false),
    ];
    let row =
        predicted_upsert_row(None, &earlier, &upsert("t1", &[("b", 3)], true)).expect("predict");
    assert_eq!(field(&row, "a"), Some(LoroValue::I64(1)));
    assert_eq!(field(&row, "b"), Some(LoroValue::I64(3)));
}

/// A replace drops the scalar fields it does not name. A delete before
/// it leaves no row to merge into.
#[test]
fn a_replace_and_a_delete_drop_earlier_fields() {
    let earlier = [upsert("t1", &[("a", 1)], false)];
    let replaced =
        predicted_upsert_row(None, &earlier, &upsert("t1", &[("b", 2)], false)).expect("predict");
    assert_eq!(field(&replaced, "a"), None);

    let earlier = [upsert("t1", &[("a", 1)], false), delete("t1")];
    let merged =
        predicted_upsert_row(None, &earlier, &upsert("t1", &[("b", 2)], true)).expect("predict");
    assert_eq!(field(&merged, "a"), None);
    assert_eq!(field(&merged, "b"), Some(LoroValue::I64(2)));
}

#[test]
fn a_delete_of_an_unbound_key_writes_no_row() {
    let plan = PhysicalPlan::Crdt(CrdtOp::DocDelete {
        collection: coll("tasks"),
        document_id: "t1".to_string(),
        surrogate: None,
        returning: None,
        rls_filters: Vec::new(),
    });
    assert!(StagedCrdtWrite::of_plan(&plan).is_none());
}

#[test]
fn doc_delete_many_reaches_every_bound_target_and_ignores_unbound_ones() {
    use nodedb_physical::physical_plan::CrdtDeleteTarget;

    let all_unbound = PhysicalPlan::Crdt(CrdtOp::DocDeleteMany {
        collection: coll("tasks"),
        targets: vec![CrdtDeleteTarget {
            document_id: "t1".to_string(),
            surrogate: None,
        }],
        returning: None,
        rls_filters: Vec::new(),
    });
    assert!(StagedCrdtWrite::of_plan(&all_unbound).is_none());

    let mixed = PhysicalPlan::Crdt(CrdtOp::DocDeleteMany {
        collection: coll("tasks"),
        targets: vec![
            CrdtDeleteTarget {
                document_id: "t1".to_string(),
                surrogate: Some(Surrogate::new(9)),
            },
            CrdtDeleteTarget {
                document_id: "t2".to_string(),
                surrogate: Some(Surrogate::new(10)),
            },
            CrdtDeleteTarget {
                document_id: "ghost".to_string(),
                surrogate: None,
            },
        ],
        returning: None,
        rls_filters: Vec::new(),
    });
    let staged_delete = StagedCrdtWrite::of_plan(&mixed).expect("bound target");
    let earlier = [
        upsert("t1", &[("a", 1)], false),
        upsert("t2", &[("a", 2)], false),
        upsert("t3", &[("a", 3)], false),
        staged_delete,
    ];
    // Both `t1` and `t2` were deleted in the batch, so a partial upsert clears `a`.
    let r1 = predicted_upsert_row(None, &earlier, &upsert("t1", &[("b", 10)], true))
        .expect("predict t1");
    assert_eq!(field(&r1, "a"), None);
    assert_eq!(field(&r1, "b"), Some(LoroValue::I64(10)));

    let r2 = predicted_upsert_row(None, &earlier, &upsert("t2", &[("b", 20)], true))
        .expect("predict t2");
    assert_eq!(field(&r2, "a"), None);
    assert_eq!(field(&r2, "b"), Some(LoroValue::I64(20)));

    // Unrelated `t3` retains its field `a`.
    let r3 = predicted_upsert_row(None, &earlier, &upsert("t3", &[("b", 30)], true))
        .expect("predict t3");
    assert_eq!(field(&r3, "a"), Some(LoroValue::I64(3)));
    assert_eq!(field(&r3, "b"), Some(LoroValue::I64(30)));
}
