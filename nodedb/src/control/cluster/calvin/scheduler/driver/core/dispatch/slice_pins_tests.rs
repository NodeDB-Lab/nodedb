use nodedb_cluster::calvin::types::{EngineKeySet, ReadWriteSet, SortedVec, VersionedReadSet};
use nodedb_physical::physical_plan::{DocumentOp, ResolvedSumTarget};
use nodedb_types::{DatabaseId, Surrogate, TenantId};

use super::*;
use crate::control::cluster::calvin::scheduler::driver::core::test_support::pins_for;

fn class_pinned(collections: &[&str]) -> TxClass {
    let mut class = TxClass::new_single_vshard(
        ReadWriteSet::new(vec![]),
        ReadWriteSet::new(vec![EngineKeySet::Document {
            collection: "orders".to_owned(),
            surrogates: SortedVec::new(vec![1]),
        }]),
        Vec::new(),
        TenantId::new(1),
        None,
        VersionedReadSet::default(),
    )
    .expect("valid class");
    let bytes = zerompk::to_msgpack_vec(&pins_for(collections)).expect("encode pins");
    class.set_config_pins(bytes.into());
    class
}

fn truncate(collection: &str, targets: Vec<ResolvedSumTarget>) -> PhysicalPlan {
    PhysicalPlan::Document(DocumentOp::Truncate {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, collection),
        restart_identity: false,
        resolved_sum_targets: targets,
        declared_primary_key: None,
    })
}

fn names(pins: &RedoPins) -> Vec<&str> {
    pins.configs
        .iter()
        .map(|pin| pin.key.collection.as_str())
        .collect()
}

/// A slice keeps the pins of what it writes and folds into, and the CRS
/// pin. Another slice's collections stay out.
#[test]
fn a_slice_keeps_its_own_collections_and_the_crs_pin() {
    let class = class_pinned(&["accounts", "items", "orders"]);
    let target = ResolvedSumTarget::new("accounts", "a1", Surrogate::new(1));
    let pins = slice_pins(&class, &[truncate("orders", vec![target])]).expect("pins");
    assert_eq!(names(&pins), vec!["accounts", "orders"]);
    assert!(pins.pinned());
}

/// A balance delta's task folds into its target row on the target's
/// vShard. The resolve writes that row, so the install requires its
/// pin, though no local plan reports the target as its collection.
#[test]
fn a_balance_delta_slice_keeps_its_target_pin() {
    let delta = PhysicalPlan::Document(DocumentOp::ApplyBalanceDelta {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "accounts"),
        document_id: "01".into(),
        surrogate: Surrogate::new(1),
        column: "balance".into(),
        delta: "5".into(),
        join_column: "id".into(),
        join_value: "a1".into(),
        declared_primary_key: None,
    });
    let class = class_pinned(&["accounts", "entries"]);
    let pins = slice_pins(&class, std::slice::from_ref(&delta)).expect("pins");
    assert_eq!(names(&pins), vec!["accounts"]);

    let missing = class_pinned(&["entries"]);
    assert!(
        slice_pins(&missing, &[delta]).is_err(),
        "a class that lacks the target's pin is refused before the stage"
    );
}

/// A slice with no local plan keeps the CRS pin alone.
#[test]
fn a_read_only_slice_keeps_only_the_crs_pin() {
    let class = class_pinned(&["orders"]);
    let pins = slice_pins(&class, &[]).expect("pins");
    assert!(pins.configs.is_empty());
    assert!(pins.pinned());
}

/// A write slice of an unpinned class is refused.
#[test]
fn a_write_slice_of_an_unpinned_class_is_refused() {
    let mut class = class_pinned(&["orders"]);
    class.set_config_pins(nodedb_types::WireBytes::default());
    assert!(slice_pins(&class, &[truncate("orders", Vec::new())]).is_err());
    let pins = slice_pins(&class, &[]).expect("a read-only slice stays unpinned");
    assert!(!pins.pinned());
}
