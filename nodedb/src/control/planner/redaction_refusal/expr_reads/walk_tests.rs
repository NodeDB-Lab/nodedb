use nodedb_physical::physical_plan::{ClusterArrayOp, QueryOp};
use nodedb_types::SystemTimeScope;

use super::*;
use crate::control::security::credential::CredentialStore;
use crate::control::security::redaction::{RedactionMode, RedactionPolicy, RedactionRule};

/// The walk reaches an array read under a post-processing tail, the shape
/// `SELECT x FROM ARRAY_SLICE(...) WHERE secret > 0` plans to.
#[test]
fn the_walk_refuses_an_array_read_under_a_tail() {
    let store = RedactionStore::new();
    store.create_policy(RedactionPolicy {
        name: "p".to_string(),
        tenant_id: 1,
        collection: "grid".to_string(),
        display_collection: "grid".to_string(),
        for_role: "support".to_string(),
        rules: vec![RedactionRule {
            field: "secret".to_string(),
            mode: RedactionMode::Hash,
        }],
    });
    let slice = PhysicalPlan::ClusterArray(ClusterArrayOp::Slice {
        array_id: nodedb_array::types::ArrayId::new(TenantId::new(1), "grid"),
        slice_msgpack: Vec::new(),
        attr_projection: Vec::new(),
        limit: None,
        slice_tile_keys: Vec::new(),
        prefix_bits: 8,
        system_time: SystemTimeScope::Current,
        valid_at_ms: None,
        zone_msgpack: Vec::new(),
        physical: false,
    });
    let tail = PhysicalPlan::Query(QueryOp::PostProcess {
        input: Box::new(slice),
        filters: Vec::new(),
        projection: Vec::new(),
        computed_columns: Vec::new(),
        window_functions: Vec::new(),
        sort_keys: Vec::new(),
        limit: None,
        offset: 0,
        distinct: false,
    });

    let tmp = tempfile::tempdir().expect("tmpdir");
    let credentials =
        CredentialStore::open(&tmp.path().join("system.redb")).expect("credential store");
    let roles = vec!["support".to_string()];
    let ctx = RefusalCtx {
        store: &store,
        tenant_id: 1,
        roles: &roles,
        database_id: nodedb_types::DatabaseId::DEFAULT,
    };
    assert!(matches!(
        walk(&tail, &ctx, credentials.catalog()),
        Err(crate::Error::RejectedAuthz { .. })
    ));
}
