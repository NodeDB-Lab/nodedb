use super::*;

fn synonym_sample() -> SynonymGroupNotApplied<'static> {
    SynonymGroupNotApplied {
        stage: "put_dispatch",
        database_id: 1,
        tenant_id: 2,
        group: "db_terms",
        error_class: "dispatch",
    }
}

#[test]
fn synonym_grouping_ignores_the_group_identity() {
    let first = synonym_sample();
    let second = SynonymGroupNotApplied {
        database_id: 90,
        tenant_id: 91,
        group: "colours",
        ..first
    };
    assert_eq!(first.grouping_key(), second.grouping_key());
    assert_eq!(first.grouping_key(), "stage=put_dispatch;cause=dispatch");
}

#[test]
fn synonym_grouping_separates_create_from_drop() {
    let create = synonym_sample();
    let drop = SynonymGroupNotApplied {
        stage: "delete_dispatch",
        ..create
    };
    assert_ne!(create.grouping_key(), drop.grouping_key());
}
