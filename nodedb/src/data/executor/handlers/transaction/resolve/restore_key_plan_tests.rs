use super::*;

const OPEN: i64 = i64::MAX;

fn spans() -> Vec<BackedUpSpan> {
    vec![
        BackedUpSpan {
            sys_from: 10,
            sys_to: Some(20),
        },
        BackedUpSpan {
            sys_from: 20,
            sys_to: None,
        },
    ]
}

/// An empty destination takes every backed-up version.
#[test]
fn an_empty_destination_takes_every_version() {
    assert_eq!(
        plan_key(&spans(), None, false, 500, OPEN),
        KeyRestore::Versions { from: 0 }
    );
}

/// A destination version above the cut is a write after the RESTORE
/// began: it stays current, and nothing installs.
#[test]
fn a_write_after_the_cut_survives() {
    assert_eq!(
        plan_key(&spans(), Some(301), true, 500, 300),
        KeyRestore::Keep
    );
}

/// Only the versions above the destination's newest ordinal install.
#[test]
fn versions_above_the_destination_install_at_their_stamps() {
    assert_eq!(
        plan_key(&spans(), Some(15), true, 500, 300),
        KeyRestore::Versions { from: 1 }
    );
    assert_eq!(
        plan_key(&spans(), Some(5), true, 500, 300),
        KeyRestore::Versions { from: 0 }
    );
}

/// A destination at or below the cut and above every backed-up version
/// gets the backup's state again, above it and the transaction.
#[test]
fn a_newer_destination_below_the_cut_is_set_again() {
    assert_eq!(
        plan_key(&spans(), Some(250), true, 500, 300),
        KeyRestore::SetAgain { at: 500 }
    );
    assert_eq!(
        plan_key(&spans(), Some(250), true, 100, 300),
        KeyRestore::SetAgain { at: 251 }
    );
}

/// A destination at the backup's newest ordinal holds the backup's
/// state: a second run of the batch installs nothing.
#[test]
fn a_destination_at_the_backups_newest_stays() {
    assert_eq!(
        plan_key(&spans(), Some(20), true, 500, 300),
        KeyRestore::Keep
    );
}

/// A key both ends absent stays absent. One the destination holds live
/// is ended again at the stamp.
#[test]
fn an_absent_key_ends_the_destinations_version() {
    let ended = [BackedUpSpan {
        sys_from: 10,
        sys_to: Some(20),
    }];
    assert_eq!(
        plan_key(&ended, Some(30), false, 500, 300),
        KeyRestore::Keep
    );
    assert_eq!(
        plan_key(&ended, Some(30), true, 500, 300),
        KeyRestore::SetAgain { at: 500 }
    );
}

/// A destination at the backup's newest ordinal with the other state, live
/// against deleted, is set again.
#[test]
fn a_destination_at_the_same_ordinal_with_another_state_is_set_again() {
    assert_eq!(
        plan_key(&spans(), Some(20), false, 500, 300),
        KeyRestore::SetAgain { at: 500 }
    );
    let ended = [BackedUpSpan {
        sys_from: 10,
        sys_to: Some(20),
    }];
    assert_eq!(
        plan_key(&ended, Some(20), true, 500, 300),
        KeyRestore::SetAgain { at: 500 }
    );
}
