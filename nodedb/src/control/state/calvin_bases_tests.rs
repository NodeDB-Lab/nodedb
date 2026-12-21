use super::*;

#[test]
fn a_mounted_vshard_waits_until_its_scheduler_keeps_it() {
    let dir = tempfile::tempdir().expect("tempdir");
    let catalog = SystemCatalog::open(&dir.path().join("system.redb")).expect("catalog");
    let bases = CalvinBases::default();

    assert!(bases.group_reaches(&[1, 2], 1), "the whole log is held");
    assert_eq!(bases.replay_floor(), Some(1));
    assert!(!bases.group_reaches(&[1, 2], 30), "index 1 is gone");

    bases
        .record_snapshot(&catalog, &[1, 2], 40)
        .expect("snapshot");
    assert_eq!(bases.generation(1), 1);
    assert!(bases.group_reaches(&[1, 2], 30));
    assert_eq!(bases.replay_floor(), Some(41));

    bases
        .record_kept(&catalog, &[(1, 41), (2, 41)])
        .expect("kept");
    assert_eq!(bases.replay_floor(), None);
    assert!(bases.group_reaches(&[1, 2], 9_000));
    assert_eq!(
        bases.replay_floor(),
        None,
        "a running scheduler waits for nothing"
    );

    // After a restart a kept vShard waits until its scheduler starts
    // again, and the log keeps all it holds meanwhile.
    let restarted = CalvinBases::default();
    restarted.load(catalog.load_calvin_bases().expect("load"), 0);
    assert!(restarted.group_reaches(&[1, 2], 9_000));
    assert_eq!(restarted.replay_floor(), Some(1));

    bases.record_lost(&catalog, 2).expect("lost");
    assert!(!bases.group_reaches(&[1, 2], 9_000));
    bases.retain_waiting(&BTreeSet::new());
    assert_eq!(
        bases.replay_floor(),
        None,
        "an unmounted group waits for nothing"
    );

    let reloaded = CalvinBases::default();
    reloaded.load(catalog.load_calvin_bases().expect("load"), 0);
    assert_eq!(reloaded.base(1), Some(CalvinBase::Kept { from: 41 }));
    assert_eq!(reloaded.base(2), None);
}

/// A sequencer snapshot installed at or above the index a running
/// scheduler caught up from skips inputs it never received. The vShard
/// waits for a data-group snapshot, also after a restart.
#[test]
fn a_sequencer_install_ends_the_kept_bases_it_skips() {
    let dir = tempfile::tempdir().expect("tempdir");
    let catalog = SystemCatalog::open(&dir.path().join("system.redb")).expect("catalog");
    let bases = CalvinBases::default();
    assert!(bases.group_reaches(&[1, 2], 1));
    bases
        .record_kept(&catalog, &[(1, 1), (2, 50)])
        .expect("kept");

    bases
        .record_sequencer_install(&catalog, 30)
        .expect("install");
    assert_eq!(bases.base(1), None, "inputs 1..=30 were skipped");
    assert_eq!(bases.base(2), Some(CalvinBase::Kept { from: 50 }));
    assert!(!bases.group_reaches(&[1], 31));
    assert_eq!(bases.replay_floor(), Some(1), "vShard 1 waits again");

    // A scheduler that caught up from below the install is kept no more.
    bases.record_kept(&catalog, &[(1, 30)]).expect("kept");
    assert_eq!(bases.base(1), None);

    let restarted = CalvinBases::default();
    restarted.load(
        catalog.load_calvin_bases().expect("load"),
        catalog.load_calvin_sequencer_install().expect("install"),
    );
    assert_eq!(restarted.base(1), None);
    assert_eq!(restarted.base(2), Some(CalvinBase::Kept { from: 50 }));
}
