use std::sync::Arc;

use super::*;

#[test]
fn a_node_without_raft_starts_every_entry() {
    assert!(matches!(
        admit_entry(None, 1, 7, 0).decision,
        EntryAdmission::Start(None)
    ));
}

/// Entries queued before an install skip what the snapshot covers and
/// start the rest.
#[tokio::test]
async fn queued_entries_at_or_below_an_installed_snapshot_are_covered() {
    let gates = Arc::new(GroupApplyGates::new());
    gates.mount(1);
    assert!(matches!(
        admit_entry(Some(&gates), 1, 5, 0).decision,
        EntryAdmission::Start(Some(_))
    ));

    let mut install = gates.install(1).await;
    assert!(matches!(
        admit_entry(Some(&gates), 1, 5, 0).decision,
        EntryAdmission::Installing
    ));
    install.adopted(5);
    drop(install);

    assert!(matches!(
        admit_entry(Some(&gates), 1, 4, 0).decision,
        EntryAdmission::Covered
    ));
    assert!(matches!(
        admit_entry(Some(&gates), 1, 5, 0).decision,
        EntryAdmission::Covered
    ));
    assert!(matches!(
        admit_entry(Some(&gates), 1, 6, 0).decision,
        EntryAdmission::Start(Some(_))
    ));
    assert!(matches!(
        admit_entry(Some(&gates), 2, 5, 0).decision,
        EntryAdmission::Start(Some(_))
    ));
}

/// A snapshot cut at applied index 12 and sent at Raft index 9 holds the
/// effects of entries 10 through 12. They reach the follower from the log
/// after the install and never start, so none applies twice. Entry 13
/// starts.
#[tokio::test]
async fn entries_between_the_raft_index_and_the_cut_never_start() {
    let gates = Arc::new(GroupApplyGates::new());
    gates.mount(1);
    gates.install(1).await.adopted(9);
    let cut = 12;
    assert!(matches!(
        admit_entry(Some(&gates), 1, 9, cut).decision,
        EntryAdmission::Covered
    ));
    for log_index in 10..=cut {
        assert!(
            matches!(
                admit_entry(Some(&gates), 1, log_index, cut).decision,
                EntryAdmission::CoveredByCut
            ),
            "entry {log_index} is in the installed state and must not apply again"
        );
    }
    assert!(matches!(
        admit_entry(Some(&gates), 1, 13, cut).decision,
        EntryAdmission::Start(Some(_))
    ));
    assert!(matches!(
        admit_entry(None, 1, 11, cut).decision,
        EntryAdmission::CoveredByCut
    ));
}

/// Every admission after an install reports the adopted index, so the
/// lane covers it before any later entry starts.
#[tokio::test]
async fn an_admission_reports_the_installed_index() {
    let gates = Arc::new(GroupApplyGates::new());
    gates.mount(1);
    assert_eq!(admit_entry(Some(&gates), 1, 3, 0).installed_through, 0);
    gates.install(1).await.adopted(7);
    assert_eq!(admit_entry(Some(&gates), 1, 6, 0).installed_through, 7);
    assert_eq!(admit_entry(Some(&gates), 1, 9, 12).installed_through, 7);
    assert_eq!(admit_entry(None, 1, 9, 0).installed_through, 0);
}

/// An install cannot start while a started write still holds its permit.
#[tokio::test]
async fn an_install_waits_for_a_started_write() {
    let gates = Arc::new(GroupApplyGates::new());
    gates.mount(1);
    let EntryAdmission::Start(permit) = admit_entry(Some(&gates), 1, 6, 0).decision else {
        panic!("open gate must start the entry");
    };
    let (release, released) = tokio::sync::oneshot::channel::<()>();
    let write = hold_permit(
        permit,
        Box::pin(async move {
            let _ = released.await;
        }),
    );
    let write = tokio::spawn(write);

    let install = {
        let gates = Arc::clone(&gates);
        tokio::spawn(async move { gates.install(1).await.adopted(6) })
    };
    tokio::task::yield_now().await;
    assert!(!install.is_finished(), "install must wait for the write");

    let _ = release.send(());
    write.await.expect("write task");
    install.await.expect("install task");
    assert!(matches!(
        admit_entry(Some(&gates), 1, 6, 0).decision,
        EntryAdmission::Covered
    ));
}
