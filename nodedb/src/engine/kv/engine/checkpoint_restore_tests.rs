use super::super::KvIdentityConflict;
use super::*;
use crate::engine::kv::sorted_index::key::SortKeyEncoder;
use crate::engine::kv::sorted_index::window::WindowConfig;

#[test]
fn checkpoint_index_restores_propagate_kv_identity_conflict() {
    let mut e = KvEngine::new(1_000, 16, 0.75, 4, 64, 1000, 1024);
    e.seed_conflicting_identity_for_test(0, 2, "colliding", 0, 1, "victim");
    let expected = KvIdentityConflict {
        database_id: 0,
        tenant_id: 2,
        collection: "colliding".into(),
        held_database_id: 0,
        held_tenant_id: 1,
        held_collection: "victim".into(),
    };

    assert_eq!(
        e.restore_field_index(RestoreFieldIndexParams {
            database_id: 0,
            tenant_id: 2,
            collection: "colliding",
            field: "f",
            field_position: 0,
            coverage: IndexCoverage::Complete,
            entries: &[],
        }),
        Err(expected.clone())
    );
    assert_eq!(
        e.restore_composite_index(RestoreCompositeIndexParams {
            database_id: 0,
            tenant_id: 2,
            collection: "colliding",
            fields: &["a".into()],
            field_positions: &[0],
            coverage: IndexCoverage::Complete,
            entries: &[],
        }),
        Err(expected.clone())
    );
    assert_eq!(
        e.restore_sorted_index(
            0,
            2,
            SortedIndexDef {
                name: "lb".into(),
                collection: "colliding".into(),
                key_column: "id".into(),
                encoder: SortKeyEncoder::new(Vec::new()),
                window: WindowConfig::none(),
            },
            &[],
        ),
        Err(expected)
    );
}
