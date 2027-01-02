use super::*;
use crate::bridge::dispatch::Dispatcher;
use crate::wal::WalManager;
use nodedb_physical::physical_plan::CalvinReplySpec;

fn state() -> (Arc<SharedState>, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = Arc::new(WalManager::open_for_testing(&dir.path().join("wal")).expect("wal"));
    let (dispatcher, _sides) = Dispatcher::new(1, 64);
    (SharedState::new(dispatcher, wal).expect("state"), dir)
}

fn meta() -> CalvinRedoMeta {
    CalvinRedoMeta {
        epoch_system_ms: 0,
        reply: CalvinReplySpec::Count(Vec::new()),
        primary_write: true,
        user_write: true,
        returning: false,
    }
}

fn stamp(position: u32) -> crate::wal::CalvinStamp {
    crate::wal::CalvinStamp {
        epoch: 4,
        position,
        vshard_id: 3,
        mirror_database: None,
    }
}

fn mirror_stamp(position: u32) -> crate::wal::CalvinStamp {
    crate::wal::CalvinStamp {
        mirror_database: Some(1024),
        ..stamp(position)
    }
}

/// A mirror's slice at the same numbers as an applied local slice still
/// installs, marks only the mirror's ledger, and reaches no scheduler.
/// A second copy of it finds its own claim.
#[tokio::test]
async fn a_mirror_slice_lives_in_its_own_ledger_and_reports_to_nobody() {
    let (state, _dir) = state();
    let handle = state.calvin.inboxes.register(3, 4);
    let ClaimOutcome::Claimed(local) = claim_inline(&state, Some(&meta()), Some(&stamp(1))) else {
        panic!("the local slice claims");
    };
    local.settle(&state, &ok());

    let ClaimOutcome::Claimed(mirrored) =
        claim_inline(&state, Some(&meta()), Some(&mirror_stamp(1)))
    else {
        panic!("the numbers of an applied local slice leave the mirror's slice free");
    };
    assert!(matches!(
        claim_inline(&state, Some(&meta()), Some(&mirror_stamp(1))),
        ClaimOutcome::Refused
    ));
    let event = mirrored.settle(&state, &ok());
    mirrored.report(&state, event).await;
    assert!(handle.inbox().take_all().is_empty());
    assert!(
        state
            .calvin
            .applied
            .get_or_create_mirror(1024, 3)
            .is_applied(4, 1)
    );

    // The chunked final of the same position reads the same ledger.
    assert!(matches!(
        claim_chunked(
            &state,
            Some(&meta()),
            &RedoStreamId::Calvin {
                vshard: 3,
                epoch: 4,
                position: 1,
                attempt: 2,
            }
            .in_mirror(Some(1024)),
        ),
        ClaimOutcome::Refused
    ));
}

fn ok() -> crate::Result<SubmitOutcome> {
    Ok(SubmitOutcome {
        response: Response {
            request_id: RequestId::new(1),
            status: Status::Ok,
            attempt: 1,
            partial: false,
            payload: Payload::empty(),
            watermark_lsn: Lsn::ZERO,
            error_code: None,
            stage_vote: None,
            read_vshards: crate::types::ReadShards::new(),
            write_set: Vec::new(),
            read_surrogates: None,
        },
        change_lsn: None,
        wal_lsn: None,
    })
}

/// A second stamped copy of a position finds the claim of the first, or
/// the position applied, and installs nothing.
#[test]
fn a_second_stamped_copy_installs_nothing() {
    let (state, _dir) = state();
    let ClaimOutcome::Claimed(first) = claim_inline(&state, Some(&meta()), Some(&stamp(1))) else {
        panic!("the first copy claims the position");
    };
    assert!(matches!(
        claim_inline(&state, Some(&meta()), Some(&stamp(1))),
        ClaimOutcome::Refused
    ));
    let event = first.settle(&state, &ok());
    assert!(matches!(event, CalvinApplyEvent::RedoApplied { .. }));
    assert!(matches!(
        claim_inline(&state, Some(&meta()), Some(&stamp(1))),
        ClaimOutcome::Refused
    ));
    assert!(matches!(
        claim_chunked(
            &state,
            Some(&meta()),
            &RedoStreamId::Calvin {
                vshard: 3,
                epoch: 4,
                position: 1,
                attempt: 2,
            }
        ),
        ClaimOutcome::Refused
    ));
}

/// The ledger holds a durable install's position by the time its
/// settle returns, before the entry concludes and the group's applied
/// index passes it. An install that is not durable releases the claim.
#[test]
fn the_ledger_marks_before_the_applied_index_passes() {
    let (state, _dir) = state();
    let ledger = state.calvin.applied.get_or_create(3);
    let ClaimOutcome::Claimed(claim) = claim_inline(&state, Some(&meta()), Some(&stamp(2))) else {
        panic!("claims");
    };
    assert!(
        !ledger.is_applied(4, 2),
        "a claim is not an applied position"
    );
    claim.settle(&state, &ok());
    assert!(ledger.is_applied(4, 2));

    let ClaimOutcome::Claimed(failing) = claim_inline(&state, Some(&meta()), Some(&stamp(5)))
    else {
        panic!("claims");
    };
    let event = failing.settle(
        &state,
        &Err(crate::Error::Internal {
            detail: "fsync failed".into(),
        }),
    );
    assert!(matches!(event, CalvinApplyEvent::RedoNotApplied { .. }));
    assert!(!ledger.is_applied(4, 5));
    assert!(
        matches!(
            claim_inline(&state, Some(&meta()), Some(&stamp(5))),
            ClaimOutcome::Claimed(_)
        ),
        "a released claim lets the next copy install"
    );
}

/// An entry with no Calvin meta claims nothing, and a Calvin meta with
/// no position is malformed.
#[test]
fn only_a_stamped_calvin_entry_claims() {
    let (state, _dir) = state();
    assert!(matches!(
        claim_inline(&state, None, Some(&stamp(1))),
        ClaimOutcome::NotCalvin
    ));
    assert!(matches!(
        claim_inline(&state, Some(&meta()), None),
        ClaimOutcome::Malformed(_)
    ));
}

/// A vShard with no running scheduler hears nothing, and its ledger
/// still holds the position.
#[tokio::test]
async fn no_scheduler_takes_no_event() {
    let (state, _dir) = state();
    let ClaimOutcome::Claimed(claim) = claim_inline(&state, Some(&meta()), Some(&stamp(3))) else {
        panic!("claims");
    };
    let event = claim.settle(&state, &ok());
    claim.report(&state, event).await;
    assert!(state.calvin.applied.get_or_create(3).is_applied(4, 3));

    let handle = state.calvin.inboxes.register(3, 4);
    let ClaimOutcome::Claimed(next) = claim_inline(&state, Some(&meta()), Some(&stamp(4))) else {
        panic!("claims");
    };
    let event = next.settle(&state, &ok());
    next.report(&state, event).await;
    assert_eq!(handle.inbox().take_all().len(), 1);
}
