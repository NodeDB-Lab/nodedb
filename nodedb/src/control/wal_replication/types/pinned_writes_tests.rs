use nodedb_physical::physical_plan::{ConfigPin, ConfigPinKey, CrsPin};

use super::*;

fn sum_target(target: &str) -> ReplicatedSumTarget {
    ReplicatedSumTarget {
        target_collection: target.into(),
        join_value: "a1".into(),
        surrogate: 7,
    }
}

fn put(resolved_sum_targets: Vec<ReplicatedSumTarget>) -> ReplicatedWrite {
    ReplicatedWrite::PointPut {
        collection: "entries".into(),
        document_id: "e1".into(),
        value: vec![0x80],
        surrogate: 1,
        resolved_sum_targets,
        returning: None,
        rls_filters: Vec::new(),
        rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
        valid_time: Default::default(),
    }
}

fn pin(collection: &str) -> Arc<ConfigPin> {
    Arc::new(ConfigPin {
        key: ConfigPinKey {
            database_id: DatabaseId::DEFAULT,
            tenant_id: TenantId::new(1),
            collection: collection.into(),
        },
        digest: 3,
        wire: vec![0x80].into(),
    })
}

/// The pins of `collections`, which the caller names in sorted order.
fn pins(collections: &[&str]) -> RedoPins {
    RedoPins {
        configs: collections.iter().map(|name| pin(name)).collect(),
        crs: Some(Arc::new(CrsPin {
            digest: 4,
            bytes: vec![0x90].into(),
        })),
    }
}

fn entry(write: ReplicatedWrite, pins: RedoPins) -> ReplicatedEntry {
    let mut entry = ReplicatedEntry::new(1, 0, 0, write);
    entry.config_pins = pins;
    entry
}

#[test]
fn a_put_names_its_collection_and_its_sum_targets() {
    let names = put(vec![sum_target("accounts")]).pinned_names();
    assert_eq!(names.required, vec!["entries".to_string()]);
    assert_eq!(names.sum_targets.len(), 1);
    assert_eq!(names.sum_targets[0].collection, "entries");
}

#[test]
fn a_deferred_target_takes_no_pin_on_the_source() {
    let write = ReplicatedWrite::PointInsert {
        collection: "entries".into(),
        document_id: "e1".into(),
        value: vec![0x80],
        if_absent: false,
        surrogate: 1,
        resolved_sum_targets: vec![sum_target("accounts")],
        deferred_sum_targets: vec!["accounts".into()],
        returning: None,
        rls_filters: Vec::new(),
        rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
        valid_time: Default::default(),
    };
    let names = write.pinned_names();
    assert_eq!(names.required, vec!["entries".to_string()]);
    assert!(names.sum_targets.is_empty());
}

#[test]
fn a_balance_delta_names_its_target() {
    let write = ReplicatedWrite::ApplyBalanceDelta {
        collection: "accounts".into(),
        document_id: "00000007".into(),
        surrogate: 7,
        column: "balance".into(),
        delta: "1".into(),
        join_column: "id".into(),
        join_value: "a1".into(),
        declared_primary_key: None,
    };
    assert_eq!(write.pinned_names().required, vec!["accounts".to_string()]);
}

#[test]
fn a_kv_or_crdt_write_requires_no_pin() {
    let crdt = ReplicatedWrite::CrdtDocUpsert {
        collection: "notes".into(),
        document_id: "n1".into(),
        surrogate: 1,
        fields: vec![0x80],
        partial: false,
        verb: nodedb_physical::physical_plan::CrdtWriteVerb::Insert,
        valid_time: Default::default(),
        returning: None,
        rls_filters: Vec::new(),
    };
    assert!(crdt.pinned_names().is_empty());
    let kv = ReplicatedWrite::KvPersist {
        collection: "cache".into(),
        key: b"k".to_vec(),
    };
    assert!(kv.pinned_names().is_empty());
}

#[test]
fn a_covered_entry_hands_its_pins_to_the_apply() {
    let mut covered = entry(
        put(vec![sum_target("accounts")]),
        pins(&["accounts", "entries"]),
    );
    let applied = covered
        .take_applied_config_pins()
        .expect("covered")
        .expect("pinned");
    assert_eq!(applied.configs.len(), 2);
}

#[test]
fn an_entry_that_requires_no_pin_applies_with_none() {
    let write = ReplicatedWrite::KvPersist {
        collection: "cache".into(),
        key: b"k".to_vec(),
    };
    let mut plain = entry(write, RedoPins::default());
    assert_eq!(plain.take_applied_config_pins(), Ok(None));
}

#[test]
fn an_entry_with_no_pins_is_refused() {
    let mut bare = entry(put(Vec::new()), RedoPins::default());
    assert_eq!(
        bare.take_applied_config_pins(),
        Err(UncoveredPins::Unpinned)
    );
}

#[test]
fn an_entry_that_leaves_a_collection_unpinned_is_refused() {
    let mut uncovered = entry(put(Vec::new()), pins(&["other"]));
    assert_eq!(
        uncovered.take_applied_config_pins(),
        Err(UncoveredPins::Missing {
            collection: "entries".into()
        })
    );
}

#[test]
fn an_entry_that_leaves_a_sum_target_unpinned_is_refused() {
    let mut uncovered = entry(put(vec![sum_target("accounts")]), pins(&["entries"]));
    assert_eq!(
        uncovered.take_applied_config_pins(),
        Err(UncoveredPins::Missing {
            collection: "accounts".into()
        })
    );
}

#[test]
fn a_refusal_is_a_final_prevalidation_refusal() {
    let error = crate::Error::from(UncoveredPins::Unpinned);
    assert!(crate::control::server::dispatch_utils::error_is_final_refusal(&error));
}

/// The replicated form and the decoded plan name the same pins.
#[test]
fn the_decoded_plan_names_the_same_pins() {
    use nodedb_physical::physical_plan::{PhysicalPlan, PinnedWrite, document_pin_needs};

    let mut write_entry = entry(put(vec![sum_target("accounts")]), RedoPins::default());
    let names = write_entry.write.pinned_names();
    let bytes = write_entry.to_bytes();
    let (_, _, plan, _) = crate::control::wal_replication::decode_replicated_entry(&bytes)
        .expect("decode")
        .expect("an entry");
    let PhysicalPlan::Document(op) = &plan else {
        panic!("expected a document plan, got {plan:?}");
    };
    let needs = document_pin_needs(op);
    let required: Vec<String> = needs
        .writes
        .iter()
        .filter(|(write, _)| write.requires_pin())
        .map(|(_, name)| name.to_string())
        .collect();
    assert_eq!(required, names.required);
    assert!(
        needs
            .writes
            .iter()
            .all(|(write, _)| *write == PinnedWrite::DocumentRows)
    );
    let targets = |all: &[RedoSumTargets]| -> Vec<String> {
        all.iter()
            .flat_map(|targets| &targets.resolved)
            .map(|target| target.target_collection.clone())
            .collect()
    };
    assert_eq!(targets(&needs.sum_targets), targets(&names.sum_targets));
    assert!(write_entry.take_applied_config_pins().is_err());
}
