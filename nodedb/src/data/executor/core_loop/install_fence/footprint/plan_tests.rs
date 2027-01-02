use nodedb_physical::physical_plan::DocumentOp;

use super::super::keys::tests::{coll, key, scope};
use super::*;

fn point_get(name: &str) -> PhysicalPlan {
    PhysicalPlan::Document(DocumentOp::PointGet {
        collection: coll(name),
        document_id: "d".into(),
        surrogate: None,
        pk_bytes: Vec::new(),
        rls_filters: Vec::new(),
        system_time: nodedb_types::SystemTimeScope::Current,
        valid_at_ms: None,
        include_version: false,
    })
}

#[test]
fn post_processing_takes_the_footprint_of_its_input() {
    let post = PhysicalPlan::Query(QueryOp::PostProcess {
        input: Box::new(point_get("a")),
        input_rows: Default::default(),
        filters: Vec::new(),
        projection: Vec::new(),
        computed_columns: Vec::new(),
        window_functions: Vec::new(),
        sort_keys: Vec::new(),
        limit: None,
        offset: 0,
        distinct: false,
    });
    assert_eq!(
        plan_footprint(&post, &scope()),
        Footprint::Keys(vec![key("a")])
    );
}

#[test]
fn a_read_keyed_from_its_name_meets_a_fence_armed_from_install_collections() {
    use super::super::super::{FenceKey, InstallFence};
    use crate::types::DatabaseId;
    use nodedb_types::QualifiedCollection;

    let other = DatabaseId::new(7);
    let stored = QualifiedCollection::new(other, "users");
    // The install's collections carry the stored names it writes.
    let installed = vec![stored.as_str().to_string()];
    let keys = FenceKey::of_stored_collections(&installed).expect("stored names");
    let fence = InstallFence::new(keys.into_iter().collect());

    // A request of the default database still keys the read by the
    // database its collection names.
    let read = read_of(&stored, &scope());
    assert_eq!(
        read,
        Footprint::Keys(vec![FenceKey::Collection {
            db: other,
            name: stored.as_str().into(),
        }])
    );
    assert!(!fence.admits(&read));
    assert!(fence.admits(&read_of(&coll("users"), &scope())));
}
