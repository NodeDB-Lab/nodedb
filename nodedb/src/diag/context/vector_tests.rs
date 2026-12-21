use super::*;

fn sample() -> VectorIndexNotApplied<'static> {
    VectorIndexNotApplied {
        stage: "set_params_dispatch",
        database_id: 1,
        tenant_id: 2,
        collection: "documents",
        field_name: "embedding",
        error_class: "dispatch",
    }
}

#[test]
fn grouping_ignores_the_index_identity() {
    let first = sample();
    let second = VectorIndexNotApplied {
        database_id: 90,
        tenant_id: 91,
        collection: "other",
        field_name: "other_emb",
        ..first
    };
    assert_eq!(first.grouping_key(), second.grouping_key());
    assert_eq!(
        first.grouping_key(),
        "stage=set_params_dispatch;cause=dispatch"
    );
}

#[test]
fn grouping_separates_create_from_drop() {
    let create = sample();
    let drop = VectorIndexNotApplied {
        stage: "drop_index_dispatch",
        ..create
    };
    assert_ne!(create.grouping_key(), drop.grouping_key());
}
