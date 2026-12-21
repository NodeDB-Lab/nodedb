use super::*;

use nodedb_physical::physical_plan::{DocumentOp, GraphOp};
use nodedb_types::{DatabaseId, QualifiedCollection, Surrogate};

fn outcome(verb: &'static str, affected: u64) -> DmlOutcome {
    DmlOutcome { verb, affected }
}

/// A tag for a statement with no plans: every task counts.
fn tag() -> StatementTag {
    StatementTag::for_plans(std::iter::empty())
}

const COUNTS: TaskTagRole = TaskTagRole::Counts;

fn entries() -> QualifiedCollection {
    QualifiedCollection::new(DatabaseId::DEFAULT, "entries")
}

/// The sum source's own insert.
fn source_insert() -> PhysicalPlan {
    PhysicalPlan::Document(DocumentOp::PointInsert {
        collection: entries(),
        document_id: "e3".to_owned(),
        value: Vec::new(),
        if_absent: false,
        surrogate: Surrogate::new(11),
        returning: None,
        rls_filters: Vec::new(),
        resolved_sum_targets: Vec::new(),
        deferred_sum_targets: vec!["accts".to_owned()],
        rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
        valid_time: Default::default(),
    })
}

/// The sum source's own delete.
fn source_delete() -> PhysicalPlan {
    PhysicalPlan::Document(DocumentOp::PointDelete {
        collection: entries(),
        document_id: "e0".into(),
        surrogate: None,
        pk_bytes: Vec::new(),
        returning: None,
        rls_filters: Vec::new(),
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
        resolved_sum_targets: Vec::new(),
    })
}

/// The cross-shard balance move the planner appends beside a sum-source
/// write.
fn balance_delta(delta: &str) -> PhysicalPlan {
    PhysicalPlan::Document(DocumentOp::ApplyBalanceDelta {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "accts"),
        document_id: "acc-0".to_owned(),
        surrogate: Surrogate::new(7),
        column: "balance".to_owned(),
        delta: delta.to_owned(),
        join_column: "account_id".to_owned(),
        join_value: "acc-0".to_owned(),
        declared_primary_key: None,
    })
}

/// Fold each task's staged outcome in plan order, as the in-transaction
/// routes of both protocols do.
fn fold_staged(plans: &[(PhysicalPlan, StagedTagKind)]) -> Option<FoldedTag> {
    let mut tag = StatementTag::for_plans(plans.iter().map(|(plan, _)| plan));
    for (plan, kind) in plans {
        tag.fold(tag.role_of(plan), staged_dml_outcome(*kind, 1))
            .expect("a derived write never mixes its verb into the tag");
    }
    tag.finish()
}

#[test]
fn empty_fold_finishes_to_none() {
    assert_eq!(tag().finish(), None);
}

#[test]
fn same_verb_sums_affected() {
    let mut tag = tag();
    tag.fold(COUNTS, outcome("INSERT", 1)).expect("first fold");
    tag.fold(COUNTS, outcome("INSERT", 0)).expect("second fold");
    tag.fold(COUNTS, outcome("INSERT", 1)).expect("third fold");
    assert_eq!(tag.finish(), Some(FoldedTag::Dml(outcome("INSERT", 2))));
}

#[test]
fn insert_and_update_fold_to_insert_in_either_order() {
    let mut first = tag();
    first.fold(COUNTS, outcome("INSERT", 1)).expect("insert");
    first
        .fold(COUNTS, outcome("UPDATE", 2))
        .expect("update after insert");
    assert_eq!(first.finish(), Some(FoldedTag::Dml(outcome("INSERT", 3))));

    let mut second = tag();
    second.fold(COUNTS, outcome("UPDATE", 2)).expect("update");
    second
        .fold(COUNTS, outcome("INSERT", 1))
        .expect("insert after update");
    assert_eq!(second.finish(), Some(FoldedTag::Dml(outcome("INSERT", 3))));
}

#[test]
fn other_verb_mix_is_an_error() {
    let mut tag = tag();
    tag.fold(COUNTS, outcome("INSERT", 1)).expect("insert");
    assert_eq!(
        tag.fold(COUNTS, outcome("DELETE", 1)),
        Err(DmlFoldError::VerbMismatch {
            first: "INSERT",
            second: "DELETE",
        })
    );
}

fn request_tag() -> StatementTag {
    StatementTag::for_request(std::iter::empty())
}

#[test]
fn a_request_of_several_verbs_answers_mixed_with_the_summed_count() {
    let mut tag = request_tag();
    tag.fold(COUNTS, outcome("UPDATE", 2)).expect("update");
    tag.fold(COUNTS, outcome("DELETE", 3)).expect("delete");
    tag.fold(COUNTS, outcome("INSERT", 1)).expect("insert");
    assert_eq!(tag.finish(), Some(FoldedTag::Dml(outcome(MIXED_VERB, 6))));
}

#[test]
fn a_truncate_adds_no_count_to_a_request_of_several_verbs() {
    let mut tag = request_tag();
    tag.fold(COUNTS, outcome("TRUNCATE", 9)).expect("truncate");
    tag.fold(COUNTS, outcome("UPDATE", 2)).expect("update");
    assert_eq!(tag.finish(), Some(FoldedTag::Dml(outcome(MIXED_VERB, 2))));
}

#[test]
fn a_request_of_one_verb_keeps_it() {
    let mut tag = request_tag();
    tag.fold(COUNTS, outcome("DELETE", 1)).expect("first");
    tag.fold(COUNTS, outcome("DELETE", 2)).expect("second");
    assert_eq!(tag.finish(), Some(FoldedTag::Dml(outcome("DELETE", 3))));
}

#[test]
fn opaque_never_changes_a_dml_tag() {
    let mut tag = tag();
    tag.fold_opaque();
    tag.fold(COUNTS, outcome("DELETE", 4)).expect("delete");
    tag.fold_opaque();
    assert_eq!(tag.finish(), Some(FoldedTag::Dml(outcome("DELETE", 4))));
}

#[test]
fn only_opaque_finishes_to_opaque() {
    let mut tag = tag();
    tag.fold_opaque();
    tag.fold_opaque();
    assert_eq!(tag.finish(), Some(FoldedTag::Opaque));
}

/// An opaque-role task adds no verb and no count, whatever it reports.
#[test]
fn an_opaque_role_folds_as_opaque() {
    let mut tag = tag();
    tag.fold(COUNTS, outcome("DELETE", 1)).expect("delete");
    tag.fold(TaskTagRole::Opaque, outcome("UPDATE", 1))
        .expect("an opaque role never mixes its verb");
    assert_eq!(tag.finish(), Some(FoldedTag::Dml(outcome("DELETE", 1))));
}

/// A DELETE of a sum-source row in a transaction block stages the delete
/// and the cross-shard balance move. The balance move is a derived
/// write, so the statement tags `DELETE 1`, never a verb mismatch.
#[test]
fn a_staged_sum_source_delete_tags_delete_1() {
    let folded = fold_staged(&[
        (source_delete(), StagedTagKind::Delete),
        (balance_delta("-4"), StagedTagKind::Update),
    ]);
    assert_eq!(folded, Some(FoldedTag::Dml(outcome("DELETE", 1))));
}

/// An INSERT of a sum-source row in a transaction block tags `INSERT 0 1`.
/// The balance move's row is not counted as an inserted row.
#[test]
fn a_staged_sum_source_insert_tags_insert_0_1() {
    let folded = fold_staged(&[
        (source_insert(), StagedTagKind::Insert),
        (balance_delta("4"), StagedTagKind::Update),
    ]);
    assert_eq!(folded, Some(FoldedTag::Dml(outcome("INSERT", 1))));
}

/// The task order does not matter: a balance move folded first still
/// adds nothing.
#[test]
fn a_derived_write_folded_first_adds_nothing() {
    let folded = fold_staged(&[
        (balance_delta("-4"), StagedTagKind::Update),
        (source_delete(), StagedTagKind::Delete),
    ]);
    assert_eq!(folded, Some(FoldedTag::Dml(outcome("DELETE", 1))));
}

/// An implicit graph edge write beside the user's own delete is derived
/// too. Its count never adds to the deleted rows.
#[test]
fn an_implicit_edge_delete_adds_no_count() {
    let edge_cleanup = PhysicalPlan::Graph(GraphOp::EdgeDeleteBatch { edges: Vec::new() });
    let folded = fold_staged(&[
        (source_delete(), StagedTagKind::Delete),
        (edge_cleanup, StagedTagKind::Delete),
    ]);
    assert_eq!(folded, Some(FoldedTag::Dml(outcome("DELETE", 1))));
}

/// A statement that is only a derived-shaped write is the user's own
/// write, so it counts.
#[test]
fn a_lone_derived_shaped_write_counts() {
    let folded = fold_staged(&[(balance_delta("4"), StagedTagKind::Update)]);
    assert_eq!(folded, Some(FoldedTag::Dml(outcome("UPDATE", 1))));
}

#[test]
fn truncate_is_the_only_count_less_verb() {
    assert!(!outcome("TRUNCATE", 0).carries_count());
    for verb in ["INSERT", "UPDATE", "DELETE", "UPSERT", "MERGE"] {
        assert!(outcome(verb, 1).carries_count(), "{verb}");
    }
}

#[test]
fn passthrough_rejects_precomposed_shapes() {
    assert!(payload_to_dml_outcome(&[], PlanKind::ArraySlice).is_err());
    assert!(payload_to_dml_outcome(&[], PlanKind::ReturningRows).is_err());
    assert!(payload_to_dml_outcome(&[], PlanKind::SingleDocument).is_err());
}

/// `KvOp::InsertOnConflictUpdate` reports the verb it resolved to; the
/// outcome follows it, and a payload with no verb is refused rather than
/// defaulted.
#[test]
fn dml_result_by_op_follows_the_reported_verb() {
    let update = nodedb_types::json_to_msgpack(&serde_json::json!({
        "affected": 1,
        "op": "update"
    }))
    .expect("encode payload");
    assert_eq!(
        payload_to_dml_outcome(&update, PlanKind::DmlResultByOp).expect("update outcome"),
        Some(outcome("UPDATE", 1))
    );

    let insert = nodedb_types::json_to_msgpack(&serde_json::json!({
        "affected": 1,
        "op": "insert"
    }))
    .expect("encode payload");
    assert_eq!(
        payload_to_dml_outcome(&insert, PlanKind::DmlResultByOp).expect("insert outcome"),
        Some(outcome("INSERT", 1))
    );

    let no_verb = nodedb_types::json_to_msgpack(&serde_json::json!({ "affected": 1 }))
        .expect("encode payload");
    assert!(payload_to_dml_outcome(&no_verb, PlanKind::DmlResultByOp).is_err());
}

/// A count-bearing response with no count is a handler bug, not a `1`.
#[test]
fn dml_outcome_requires_a_reported_count() {
    assert!(payload_to_dml_outcome(&[], PlanKind::DmlResult("DELETE")).is_err());
    let payload = nodedb_types::json_to_msgpack(&serde_json::json!({ "affected": 0 }))
        .expect("encode count payload");
    assert_eq!(
        payload_to_dml_outcome(&payload, PlanKind::DmlResult("DELETE")).expect("delete"),
        Some(outcome("DELETE", 0))
    );
}

/// The fold reads the neutral outcome: a count for the count-bearing
/// kinds, nothing for an opaque execution, a refusal for row kinds.
#[test]
fn dml_outcome_follows_plan_kind() {
    let payload = nodedb_types::json_to_msgpack(&serde_json::json!({ "affected": 2 }))
        .expect("encode count payload");
    assert_eq!(
        payload_to_dml_outcome(&payload, PlanKind::DmlResult("INSERT")).expect("insert"),
        Some(outcome("INSERT", 2))
    );
    assert_eq!(
        payload_to_dml_outcome(&[], PlanKind::Execution).expect("opaque"),
        None
    );
    assert!(payload_to_dml_outcome(&[], PlanKind::MultiRow).is_err());
    assert!(payload_to_dml_outcome(&[], PlanKind::ReturningRows).is_err());
}

/// Staged outcomes carry the verb the staging gate decided.
#[test]
fn staged_outcome_maps_kind_to_verb() {
    assert_eq!(
        staged_dml_outcome(StagedTagKind::KvUpsert { updated: true }, 1),
        outcome("UPDATE", 1)
    );
    assert_eq!(
        staged_dml_outcome(StagedTagKind::Merge, 4),
        outcome("MERGE", 4)
    );
}

/// A staged `TRUNCATE` is the count-less verb.
#[test]
fn staged_truncate_carries_no_count() {
    let staged = staged_dml_outcome(StagedTagKind::Truncate, 0);
    assert_eq!(staged, outcome("TRUNCATE", 0));
    assert!(!staged.carries_count());
}

/// A TRUNCATE payload with no count, as a Calvin TRUNCATE stages it,
/// answers the bare tag. A count-bearing verb still requires one.
#[test]
fn a_returning_statement_never_finishes_with_opaque_ok() {
    let mut returning_insert = source_insert();
    if let PhysicalPlan::Document(DocumentOp::PointInsert { returning, .. }) = &mut returning_insert
    {
        *returning = Some(nodedb_physical::physical_plan::ReturningSpec {
            columns: nodedb_physical::physical_plan::ReturningColumns::Star,
            precommit: None,
        });
    }
    let delta = balance_delta("4");
    let plans = [&returning_insert, &delta];
    let mut tag = StatementTag::for_plans(plans);
    assert_eq!(tag.role_of(&delta), TaskTagRole::Opaque);
    tag.fold(TaskTagRole::Opaque, outcome("UPDATE", 1))
        .expect("opaque role folds without error");
    assert_eq!(tag.finish(), None);
}

#[test]
fn a_count_less_truncate_payload_answers_the_bare_tag() {
    assert_eq!(
        dml_outcome_from_payload(&[], "TRUNCATE").expect("truncate"),
        outcome("TRUNCATE", 0)
    );
    assert!(dml_outcome_from_payload(&[], "DELETE").is_err());
}
