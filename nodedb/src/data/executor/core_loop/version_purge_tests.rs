use super::*;

fn retained(collection: &str, horizon: Option<i64>) -> RetainedHistory {
    RetainedHistory {
        database_id: 3,
        tenant_id: 1,
        collection: collection.into(),
        horizon,
    }
}

fn pass(retained: Vec<RetainedHistory>) -> PurgePass {
    PurgePass {
        horizon: 100,
        retained,
        mirror_floors: Vec::new(),
        pending: VecDeque::new(),
    }
}

/// A mirror's floor limits its plain and retained stores, and no other
/// database's. A collection that keeps its whole history still does.
#[test]
fn a_mirror_floor_limits_only_its_own_database() {
    let mut pass = pass(vec![retained("audit", Some(40)), retained("keep", None)]);
    pass.mirror_floors = vec![MirrorHistoryFloor {
        database_id: 3,
        floor: 30,
    }];
    assert_eq!(pass.horizon_of(3, 1, "plain"), Some(30));
    assert_eq!(pass.horizon_of(3, 1, "audit"), Some(30));
    assert_eq!(pass.horizon_of(3, 1, "keep"), None);
    assert_eq!(pass.horizon_of(4, 1, "plain"), Some(100));
    assert_eq!(pass.tenant_horizon(4, 1), Some(100));
    pass.retained.pop();
    assert_eq!(pass.tenant_horizon(3, 1), Some(30));
}

#[test]
fn a_retained_collection_purges_at_its_own_horizon() {
    let pass = pass(vec![retained("audit", Some(40)), retained("keep", None)]);
    assert_eq!(pass.horizon_of(3, 1, "plain"), Some(100));
    assert_eq!(pass.horizon_of(3, 1, "3/audit"), Some(40));
    assert_eq!(pass.horizon_of(3, 1, "audit"), Some(40));
    assert_eq!(
        pass.horizon_of(3, 1, "3/audit:emb"),
        Some(40),
        "a vector key"
    );
    assert_eq!(pass.horizon_of(3, 1, "3/auditx"), Some(100));
    assert_eq!(
        pass.horizon_of(3, 2, "3/audit"),
        Some(100),
        "another tenant"
    );
    assert_eq!(pass.horizon_of(3, 1, "3/keep"), None);
}

#[test]
fn a_tenant_horizon_is_the_lowest_of_its_collections() {
    assert_eq!(pass(vec![]).tenant_horizon(3, 1), Some(100));
    assert_eq!(
        pass(vec![retained("audit", Some(40))]).tenant_horizon(3, 1),
        Some(40)
    );
    assert_eq!(
        pass(vec![retained("audit", Some(40)), retained("keep", None)]).tenant_horizon(3, 1),
        None
    );
}
