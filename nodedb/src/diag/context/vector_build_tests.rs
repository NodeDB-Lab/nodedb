use super::*;

fn sample() -> VectorBuildNotInstalled<'static> {
    VectorBuildNotInstalled {
        stage: "build",
        kind: "seal",
        database_id: 1,
        tenant_id: 2,
        index: "docs:emb",
        segment: 3,
        error_class: "dimension mismatch",
    }
}

#[test]
fn grouping_ignores_the_index_and_segment() {
    let first = sample();
    let second = VectorBuildNotInstalled {
        database_id: 9,
        tenant_id: 8,
        index: "other:emb",
        segment: 70,
        ..sample()
    };
    assert_eq!(first.grouping_key(), second.grouping_key());
}

#[test]
fn grouping_separates_first_builds_from_rebuilds() {
    let rebuild = VectorBuildNotInstalled {
        kind: "rebuild",
        ..sample()
    };
    assert_ne!(sample().grouping_key(), rebuild.grouping_key());
}

#[test]
fn grouping_ignores_the_core() {
    let a = VectorBuilderUnavailable {
        cause: "disconnected",
        core_id: 0,
        error_class: "",
    };
    let b = VectorBuilderUnavailable { core_id: 7, ..a };
    assert_eq!(a.grouping_key(), b.grouping_key());
}
