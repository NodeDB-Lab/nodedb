use super::*;

fn owner(owner: DocIndexOwner, case_insensitive: bool) -> MaintainedOwner {
    MaintainedOwner {
        owner,
        is_array: false,
        unique: false,
        case_insensitive,
        predicate: None,
    }
}

#[test]
fn a_named_owner_decides_the_shape_over_the_declared_field() {
    let mut set = MaintainedIndexSet::empty(0, 1, "users");
    set.add_owner("$.email", owner(DocIndexOwner::Declared, false));
    set.add_owner(
        "$.email",
        owner(DocIndexOwner::Named("by_email".into()), true),
    );
    assert!(set.shape("$.email").expect("kept").case_insensitive);

    set.remove_owner("$.email", &DocIndexOwner::Named("by_email".into()));
    let shape = set.shape("$.email").expect("the declared field keeps it");
    assert!(!shape.case_insensitive);

    set.remove_owner("$.email", &DocIndexOwner::Declared);
    assert!(set.shape("$.email").is_none());
    assert!(set.paths.is_empty());
}

#[test]
fn a_path_judges_unique_while_a_unique_owner_has_the_entry_shape() {
    let unique = |name: &str, case_insensitive: bool| MaintainedOwner {
        unique: true,
        ..owner(DocIndexOwner::Named(name.into()), case_insensitive)
    };
    let judges = |set: &MaintainedIndexSet| {
        set.paths
            .iter()
            .find(|p| p.path == "$.code")
            .is_some_and(MaintainedPath::judges_unique)
    };
    let mut set = MaintainedIndexSet::empty(0, 1, "codes");
    set.add_owner("$.code", owner(DocIndexOwner::Declared, false));
    assert!(!judges(&set), "a declared field is not unique");

    set.add_owner("$.code", unique("by_code", false));
    assert!(judges(&set));

    set.add_owner("$.code", owner(DocIndexOwner::Named("plain".into()), false));
    assert!(
        judges(&set),
        "a newer plain index of the same shape keeps the unique entries"
    );

    set.add_owner("$.code", owner(DocIndexOwner::Named("folded".into()), true));
    assert!(
        !judges(&set),
        "the entries follow a shape no unique owner has"
    );
}

#[test]
fn top_level_mode_keeps_each_top_level_path_unless_an_owner_is_stored() {
    let mut set = MaintainedIndexSet::empty(0, 1, "users");
    assert!(set.is_empty());
    set.top_level = true;
    assert!(!set.is_empty());
    assert_eq!(set.effective("$.email"), Some(&TOP_LEVEL_OWNER));
    assert!(set.effective("$.a.b").is_none());
    assert!(set.effective("$.tags[]").is_none());

    set.add_owner(
        "$.email",
        owner(DocIndexOwner::Named("by_email".into()), true),
    );
    assert!(set.shape("$.email").expect("kept").case_insensitive);
    set.remove_owner("$.email", &DocIndexOwner::Named("by_email".into()));
    assert_eq!(set.shape("$.email"), Some(TOP_LEVEL_OWNER.shape()));
}

#[test]
fn a_fence_orders_by_incarnation_then_descriptor_version() {
    let at = |wall: u64, version: u64| DocIndexFence {
        incarnation: Hlc::new(wall, 0),
        descriptor_version: version,
    };
    let named = DocIndexOwner::Named("by_email".into());
    let mut set = MaintainedIndexSet::empty(0, 1, "users");
    assert_eq!(
        set.judge("$.email", &named, at(1, 1)),
        FenceVerdict::NewIncarnation
    );
    set.reset(Hlc::new(1, 0));
    set.raise_fence("$.email", &named, at(1, 5));
    assert!(!set.is_empty(), "a held fence keeps the row");
    assert_eq!(set.judge("$.email", &named, at(1, 4)), FenceVerdict::Stale);
    assert_eq!(set.judge("$.email", &named, at(1, 5)), FenceVerdict::Apply);
    assert_eq!(
        set.judge("$.email", &DocIndexOwner::Declared, at(1, 1)),
        FenceVerdict::Apply,
        "another owner has its own fence"
    );
    assert_eq!(
        set.judge("$.email", &named, at(0, 99)),
        FenceVerdict::Stale,
        "an older incarnation is stale at any version"
    );
    assert_eq!(
        set.judge("$.email", &named, at(2, 1)),
        FenceVerdict::NewIncarnation
    );
    set.raise_fence("$.email", &named, at(1, 3));
    assert_eq!(set.fence_of("$.email", &named), Some(at(1, 5)));
}

#[test]
fn a_top_level_path_names_exactly_one_key() {
    assert_eq!(top_level_path("email").as_deref(), Some("$.email"));
    assert!(top_level_path("").is_none());
    assert!(top_level_path("a.b").is_none());
    assert!(top_level_path("tags[]").is_none());
    assert!(is_top_level_path("$.email"));
    assert!(!is_top_level_path("$.a.b"));
    assert!(!is_top_level_path("email"));
    assert!(!is_top_level_path("$"));
}

#[test]
fn a_second_apply_of_one_build_changes_nothing() {
    let mut set = MaintainedIndexSet::empty(0, 1, "users");
    let spec = owner(DocIndexOwner::Named("by_email".into()), false);
    set.add_owner("$.email", spec.clone());
    let once = set.clone();
    set.add_owner("$.email", spec);
    assert_eq!(set, once);
}

#[test]
fn removing_an_absent_owner_changes_nothing() {
    let mut set = MaintainedIndexSet::empty(0, 1, "users");
    set.add_owner("$.email", owner(DocIndexOwner::Declared, false));
    let before = set.clone();
    set.remove_owner("$.email", &DocIndexOwner::Named("gone".into()));
    assert_eq!(set, before);
}

#[test]
fn a_set_round_trips_through_its_bytes() {
    let mut set = MaintainedIndexSet::empty(3, 7, "a:b");
    set.add_owner("$.tags", owner(DocIndexOwner::Declared, false));
    let bytes = set.to_bytes().expect("encode");
    assert_eq!(
        MaintainedIndexSet::from_bytes(&set.key(), &bytes).expect("decode"),
        set
    );
    assert_eq!(set.key(), "3:7:a:b");
}
