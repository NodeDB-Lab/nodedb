use super::*;

const TENANT: TenantId = TenantId::new(7);
const DB: DatabaseId = DatabaseId::DEFAULT;

/// A source and a target that provably do NOT share a vShard, so the tests
/// below exercise the path this module exists for.
fn cross_shard_pair() -> (String, String) {
    let source = "settle_entries".to_string();
    let home = CollectionKey::from_bare(DB, &source).vshard();
    let target = (0..2048)
        .map(|i| format!("settle_accounts_{i}"))
        .find(|candidate| CollectionKey::from_bare(DB, candidate).vshard() != home)
        .unwrap_or_else(|| panic!("the routing domain must hold more than one vShard"));
    (source, target)
}

fn binding(target: &str) -> MaterializedSumBinding {
    MaterializedSumBinding {
        target_collection: target.to_string(),
        target_column: "balance".to_string(),
        join_column: "account_id".to_string(),
        value_expr: nodedb_query::expr::SqlExpr::Column("amount".to_string()),
        declared_primary_key: None,
    }
}

fn row(account: &str, amount: i64) -> nodedb_types::Value {
    nodedb_types::Value::from(serde_json::json!({"account_id": account, "amount": amount}))
}

/// The resolution the resolve pass produces for `target`: every entry names
/// the target collection it was resolved against.
fn resolution(target: &str, entries: &[(&str, u32)]) -> Vec<ResolvedSumTarget> {
    entries
        .iter()
        .map(|(join_value, surrogate)| {
            ResolvedSumTarget::new(target, *join_value, Surrogate::new(*surrogate))
        })
        .collect()
}

fn delta_of(task: &PhysicalTask) -> (String, String) {
    match &task.plan {
        PhysicalPlan::Document(DocumentOp::ApplyBalanceDelta {
            join_value, delta, ..
        }) => (join_value.clone(), delta.clone()),
        other => panic!("a settled balance must be an ApplyBalanceDelta: {other:?}"),
    }
}

/// A DELETE ships the row's whole value back OFF the target, homed on the
/// target's own vShard.
#[test]
fn a_delete_ships_a_negative_delta_homed_on_the_target() {
    let (source, target) = cross_shard_pair();
    let old = row("acc-1", 25);
    let images = vec![(Some(old), None)];
    let input = SettleInput {
        source_collection: &source,
        images: &images,
        source_row: Some(Surrogate::new(11)),
        observed_at: 42,
        crs: &nodedb_crs::CrsContext::builtin_only(),
    };
    let settlement = settle_cross_shard_images(
        &[binding(&target)],
        &input,
        &resolution(&target, &[("acc-1", 500)]),
        None,
        TENANT,
        DB,
    )
    .expect("settle");

    assert_eq!(settlement.tasks.len(), 1);
    assert_eq!(delta_of(&settlement.tasks[0]).1, "-25");
    assert_eq!(
        settlement.tasks[0].vshard_id,
        sum_target_vshard(DB, &target),
        "the balance must be homed where the TARGET's rows live"
    );
    assert_eq!(
        settlement.shipped,
        vec![SumTargetKey::new(&target, "acc-1")]
    );
}

/// The join-key MOVE ships TWO tasks: the abandoned target loses the old
/// value, the joined target gains the new one.
#[test]
fn a_join_key_move_ships_two_sibling_tasks() {
    let (source, target) = cross_shard_pair();
    let images = vec![(Some(row("acc-1", 25)), Some(row("acc-2", 40)))];
    let input = SettleInput {
        source_collection: &source,
        images: &images,
        source_row: Some(Surrogate::new(11)),
        observed_at: 42,
        crs: &nodedb_crs::CrsContext::builtin_only(),
    };
    let settlement = settle_cross_shard_images(
        &[binding(&target)],
        &input,
        &resolution(&target, &[("acc-1", 500), ("acc-2", 501)]),
        None,
        TENANT,
        DB,
    )
    .expect("settle");

    assert_eq!(settlement.tasks.len(), 2, "a move touches two target rows");
    assert_eq!(
        delta_of(&settlement.tasks[0]),
        ("acc-1".to_string(), "-25".to_string())
    );
    assert_eq!(
        delta_of(&settlement.tasks[1]),
        ("acc-2".to_string(), "40".to_string())
    );
    assert_eq!(
        settlement.shipped,
        vec![
            SumTargetKey::new(&target, "acc-1"),
            SumTargetKey::new(&target, "acc-2")
        ],
        "BOTH sides must be deferred; a side left resolved is applied twice"
    );
}

/// An UPDATE that keeps its join key ships only the DIFFERENCE.
#[test]
fn an_in_place_update_ships_the_difference() {
    let (source, target) = cross_shard_pair();
    let images = vec![(Some(row("acc-1", 25)), Some(row("acc-1", 40)))];
    let input = SettleInput {
        source_collection: &source,
        images: &images,
        source_row: Some(Surrogate::new(11)),
        observed_at: 42,
        crs: &nodedb_crs::CrsContext::builtin_only(),
    };
    let settlement = settle_cross_shard_images(
        &[binding(&target)],
        &input,
        &resolution(&target, &[("acc-1", 500)]),
        None,
        TENANT,
        DB,
    )
    .expect("settle");
    assert_eq!(delta_of(&settlement.tasks[0]).1, "15");
}

/// A net-zero UPDATE ships no task — and STILL defers, because the source
/// core applying its own non-zero halves will double-count them.
#[test]
fn a_net_zero_update_defers_without_shipping() {
    let (source, target) = cross_shard_pair();
    let images = vec![(Some(row("acc-1", 25)), Some(row("acc-1", 25)))];
    let input = SettleInput {
        source_collection: &source,
        images: &images,
        source_row: Some(Surrogate::new(11)),
        observed_at: 42,
        crs: &nodedb_crs::CrsContext::builtin_only(),
    };
    let settlement = settle_cross_shard_images(
        &[binding(&target)],
        &input,
        &resolution(&target, &[("acc-1", 500)]),
        None,
        TENANT,
        DB,
    )
    .expect("settle");
    assert!(settlement.tasks.is_empty());
    assert_eq!(
        settlement.shipped,
        vec![SumTargetKey::new(&target, "acc-1")]
    );
}

/// A CO-RESIDENT binding is left entirely alone: nothing shipped, nothing
/// deferred, no read entry — the source transaction still owns it.
#[test]
fn a_co_resident_binding_is_not_settled_here() {
    let (source, _) = cross_shard_pair();
    let images = vec![(Some(row("acc-1", 25)), None)];
    let input = SettleInput {
        source_collection: &source,
        images: &images,
        source_row: Some(Surrogate::new(11)),
        observed_at: 42,
        crs: &nodedb_crs::CrsContext::builtin_only(),
    };
    // A binding whose target IS the source collection is co-resident by
    // construction, whatever the hash function does.
    let settlement = settle_cross_shard_images(
        &[binding(&source)],
        &input,
        &resolution(&source, &[("acc-1", 500)]),
        None,
        TENANT,
        DB,
    )
    .expect("settle");
    assert!(settlement.tasks.is_empty());
    assert!(settlement.shipped.is_empty());
    assert!(settlement.reads.is_empty());
}

/// The settled images are stamped as a read of the ONE source row, so a
/// concurrent write to that row aborts the statement rather than committing
/// a delta folded from an image that has moved.
#[test]
fn a_settlement_stamps_the_image_it_was_folded_from() {
    let (source, target) = cross_shard_pair();
    let images = vec![(Some(row("acc-1", 25)), None)];
    let input = SettleInput {
        source_collection: &source,
        images: &images,
        source_row: Some(Surrogate::new(11)),
        observed_at: 42,
        crs: &nodedb_crs::CrsContext::builtin_only(),
    };
    let settlement = settle_cross_shard_images(
        &[binding(&target)],
        &input,
        &resolution(&target, &[("acc-1", 500)]),
        None,
        TENANT,
        DB,
    )
    .expect("settle");
    assert_eq!(settlement.reads.len(), 1);
    assert_eq!(settlement.reads[0].collection, source);
    assert_eq!(
        settlement.reads[0].key,
        ReadKey::Point {
            repr: ReadPoint::Surrogate(11)
        }
    );
    assert_eq!(
        settlement.reads[0].observed_at,
        Some(42),
        "the entry carries the cut the image read took"
    );
}

/// A predicate-shaped settlement observes the whole collection, so its
/// entry is collection-scoped: a row that JOINS the match set after the
/// scan must invalidate it too.
#[test]
fn a_predicate_settlement_stamps_a_collection_scoped_read() {
    let (source, target) = cross_shard_pair();
    let images = vec![(Some(row("acc-1", 25)), None)];
    let input = SettleInput {
        source_collection: &source,
        images: &images,
        source_row: None,
        observed_at: 42,
        crs: &nodedb_crs::CrsContext::builtin_only(),
    };
    let settlement = settle_cross_shard_images(
        &[binding(&target)],
        &input,
        &resolution(&target, &[("acc-1", 500)]),
        None,
        TENANT,
        DB,
    )
    .expect("settle");
    assert_eq!(settlement.reads[0].key, ReadKey::Predicate);
}

/// A pair a shipped task addresses is removed from the resolution — that
/// removal IS the instruction that stops the source core applying it —
/// unless a co-resident binding still needs the same pair resolved.
#[test]
fn shipping_removes_the_resolution_but_keeps_what_is_still_needed() {
    let mut resolved = resolution("accounts", &[("acc-1", 500), ("acc-2", 501)]);
    omit_shipped(
        &mut resolved,
        &[
            SumTargetKey::new("accounts", "acc-1"),
            SumTargetKey::new("accounts", "acc-2"),
        ],
        &[SumTargetKey::new("accounts", "acc-2")],
    );
    assert_eq!(resolved, resolution("accounts", &[("acc-2", 501)]));
}

/// Shipping a CROSS-SHARD binding's join value must not strip the
/// resolution of a SIBLING binding that reads the same join column into a
/// different target.
///
/// Keyed on the join value alone, the shipment below will remove both
/// entries and the co-resident target's delta will be dropped: no error,
/// a total silently short by the row's whole value.
#[test]
fn shipping_one_target_leaves_a_sibling_targets_resolution_intact() {
    let mut resolved = vec![
        ResolvedSumTarget::new("accounts", "acc-1", Surrogate::new(500)),
        ResolvedSumTarget::new("audit_totals", "acc-1", Surrogate::new(900)),
    ];
    omit_shipped(
        &mut resolved,
        &[SumTargetKey::new("accounts", "acc-1")],
        &[SumTargetKey::new("audit_totals", "acc-1")],
    );
    assert_eq!(
        resolved,
        vec![ResolvedSumTarget::new(
            "audit_totals",
            "acc-1",
            Surrogate::new(900)
        )]
    );
}
