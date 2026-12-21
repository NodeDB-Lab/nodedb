use std::time::Duration;

use nodedb_mem::{EngineId, MemError};

use super::*;
use crate::control::server::shared::ddl::neutral::collection::copy_from::row_memory::test_support::memory_of;

const BUDGET: usize = 1 << 16;

fn held(memory: &ScopedMemory) -> usize {
    memory.governor().budget(EngineId::Query).allocated()
}

#[tokio::test]
async fn a_set_too_large_for_the_budget_names_its_size_and_the_limit() {
    let gate = SetGate::new(memory_of(BUDGET));
    let needed = BUDGET as u64 + 1;
    let Err(DriveError::Memory {
        needed: found,
        refusal,
    }) = gate.admit(needed).await
    else {
        panic!("a set over the budget is refused");
    };
    assert_eq!(found, needed);
    assert!(matches!(
        refusal,
        MemError::BudgetExhausted { limit: BUDGET, .. }
    ));
}

#[tokio::test]
async fn every_reserved_byte_returns_when_the_set_drops() {
    let memory = memory_of(BUDGET);
    let gate = SetGate::new(memory.clone());
    let set = gate.admit(1000).await.expect("under the budget");
    assert_eq!(held(&memory), 1000);
    drop(set);
    assert_eq!(held(&memory), 0);
}

/// Two loads on one governor share its bound, so the second cannot take
/// what the first holds.
#[tokio::test]
async fn two_loads_share_one_bound() {
    let memory = memory_of(BUDGET);
    let first = SetGate::new(memory.clone());
    let second = SetGate::new(memory.clone());
    let held_set = first.admit(BUDGET as u64).await.expect("fits");
    assert!(matches!(
        second.admit(1).await,
        Err(DriveError::Memory { .. })
    ));
    drop(held_set);
    assert!(second.admit(1).await.is_ok());
}

/// The load's own earlier set holds the budget. The next set waits for it
/// instead of refusing the load.
#[tokio::test]
async fn a_set_waits_for_the_loads_own_sets_to_drain() {
    let memory = memory_of(BUDGET);
    let gate = SetGate::new(memory.clone());
    let earlier = gate.admit(BUDGET as u64).await.expect("fits");
    let waiting = gate.clone();
    let next = tokio::spawn(async move { waiting.admit(BUDGET as u64).await.is_ok() });
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert!(!next.is_finished(), "the budget is still held");
    drop(earlier);
    assert!(next.await.expect("the task ends"));
}

#[test]
fn open_rounds_keep_their_reservations_until_the_load_ends() {
    let memory = memory_of(BUDGET);
    let mut open = OpenReservation::new(memory.clone());
    open.reserve(1000).expect("first round");
    open.reserve(2000).expect("second round");
    assert_eq!(held(&memory), 3000);
    assert!(matches!(
        open.reserve(BUDGET as u64),
        Err(DriveError::Memory { .. })
    ));
    drop(open);
    assert_eq!(held(&memory), 0);
}
