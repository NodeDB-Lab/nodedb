use super::*;

fn cut(hlc: u64) -> OrderedCut {
    OrderedCut {
        hlc,
        restore_point: 0,
        capture: None,
        mirror: None,
    }
}

#[test]
fn one_driver_runs_per_cut() {
    let barriers = CutBarriers::new();
    assert!(barriers.claim_driver(&cut(5)));
    assert!(!barriers.claim_driver(&cut(5)), "a copy finds the driver");
    assert!(barriers.claim_driver(&cut(6)), "another cut has its own");
    barriers.driver_stopped(cut(5).key());
    assert!(
        barriers.claim_driver(&cut(5)),
        "a stopped driver starts again"
    );
}

#[test]
fn the_first_applied_barrier_keeps_its_index() {
    let barriers = CutBarriers::new();
    let key = cut(5).key();
    assert_eq!(barriers.applied(key, 1), None);
    barriers.note_applied(&cut(5), 1, 40);
    barriers.note_applied(&cut(5), 1, 52);
    assert_eq!(barriers.applied(key, 1), Some(40));
    assert_eq!(barriers.applied(key, 2), None, "a barrier binds its group");
    assert_eq!(barriers.cut(key), Some(cut(5)));
}

#[test]
fn a_group_lists_the_barriers_it_applied_in_key_order() {
    let barriers = CutBarriers::new();
    barriers.note_applied(&cut(9), 1, 60);
    barriers.note_applied(&cut(5), 1, 40);
    barriers.note_applied(&cut(7), 2, 50);
    barriers.claim_driver(&cut(8));
    assert_eq!(
        barriers.applied_in_group(1),
        [(cut(5), 40), (cut(9), 60)],
        "only applied barriers of the group, by cut key"
    );
    assert_eq!(barriers.applied_in_group(3), []);
}

/// A lost proposal is forgotten only when it is the one recorded.
#[test]
fn a_lost_proposal_is_forgotten_once() {
    let barriers = CutBarriers::new();
    let key = cut(5).key();
    barriers.claim_driver(&cut(5));
    assert_eq!(barriers.proposal(key, 1), None);

    let proposed = Proposed {
        term: 3,
        log_index: 17,
    };
    barriers.note_proposed(key, 1, proposed);
    assert_eq!(barriers.proposal(key, 1), Some(proposed));
    assert_eq!(barriers.proposal(key, 2), None, "another group");

    barriers.forget_proposal(
        key,
        1,
        Proposed {
            term: 2,
            log_index: 9,
        },
    );
    assert_eq!(
        barriers.proposal(key, 1),
        Some(proposed),
        "an older loss keeps the newer proposal"
    );
    barriers.forget_proposal(key, 1, proposed);
    assert_eq!(barriers.proposal(key, 1), None);
}

#[tokio::test]
async fn an_applied_barrier_wakes_a_waiter() {
    let barriers = std::sync::Arc::new(CutBarriers::new());
    let waiter = std::sync::Arc::clone(&barriers);
    let woken = tokio::spawn(async move {
        let notified = waiter.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if waiter.applied(cut(5).key(), 1).is_none() {
            notified.await;
        }
        waiter.applied(cut(5).key(), 1)
    });
    tokio::task::yield_now().await;
    barriers.note_applied(&cut(5), 1, 8);
    let applied = tokio::time::timeout(Duration::from_secs(5), woken)
        .await
        .expect("the waiter wakes")
        .expect("the waiter runs");
    assert_eq!(applied, Some(8));
}
