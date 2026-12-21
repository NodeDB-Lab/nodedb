use std::sync::atomic::{AtomicBool, Ordering};

use super::*;
use crate::control::security::catalog::SystemCatalog;

#[derive(Default)]
struct MemPersist {
    state: Mutex<(u64, u64)>,
    fail: AtomicBool,
}

impl MemPersist {
    fn check_fail(&self) -> crate::Result<()> {
        if self.fail.load(Ordering::Acquire) {
            return Err(crate::Error::Storage {
                engine: "test".into(),
                detail: "injected".into(),
            });
        }
        Ok(())
    }
}

impl DatabaseHwmPersist for MemPersist {
    fn checkpoint_reserve(&self, hwm: u64, reserve_index: u64) -> crate::Result<()> {
        self.check_fail()?;
        *self.state.lock().unwrap() = (hwm, reserve_index);
        Ok(())
    }

    fn load(&self) -> crate::Result<u64> {
        Ok(self.state.lock().unwrap().0)
    }

    fn load_reserve_index(&self) -> crate::Result<u64> {
        Ok(self.state.lock().unwrap().1)
    }
}

/// The space of a fixture that runs no cluster.
const NO_CLUSTER: u64 = 0;

fn reopen(persist: &dyn DatabaseHwmPersist) -> DatabaseRegistry {
    DatabaseRegistry::from_persisted(
        persist.load().unwrap(),
        persist.load_reserve_index().unwrap(),
    )
}

#[test]
fn first_reservation_is_user_db_start_and_persisted() {
    let persist = MemPersist::default();
    let reg = DatabaseRegistry::new();
    let id = reg.reserve_at_index(1, NO_CLUSTER, &persist).unwrap();
    assert_eq!(id, Some(DatabaseId::new(USER_DB_START)));
    assert_eq!(persist.load().unwrap(), USER_DB_START);
    assert_eq!(persist.load_reserve_index().unwrap(), 1);
}

#[test]
fn hwm_below_user_start_is_floored() {
    let persist = MemPersist::default();
    let reg = DatabaseRegistry::from_persisted(500, 0);
    assert_eq!(
        reg.reserve_at_index(1, NO_CLUSTER, &persist).unwrap(),
        Some(DatabaseId::new(USER_DB_START))
    );
}

#[test]
fn persist_error_is_returned_and_leaves_the_counter() {
    let persist = MemPersist::default();
    let reg = DatabaseRegistry::new();
    persist.fail.store(true, Ordering::Release);
    assert!(reg.reserve_at_index(1, NO_CLUSTER, &persist).is_err());
    persist.fail.store(false, Ordering::Release);
    assert_eq!(
        reg.reserve_at_index(1, NO_CLUSTER, &persist).unwrap(),
        Some(DatabaseId::new(USER_DB_START))
    );
}

/// Two nodes applying the same log compute the same ids.
#[test]
fn reservations_agree_across_nodes() {
    let (pa, pb) = (MemPersist::default(), MemPersist::default());
    let (a, b) = (DatabaseRegistry::new(), DatabaseRegistry::new());
    for index in [3, 8, 9] {
        assert_eq!(
            a.reserve_at_index(index, NO_CLUSTER, &pa).unwrap(),
            b.reserve_at_index(index, NO_CLUSTER, &pb).unwrap()
        );
    }
    assert_eq!(a.current_hwm(), USER_DB_START + 2);
}

/// Two clusters issue disjoint ids, each below the JSON exact-integer
/// bound and above the reserved range.
#[test]
fn two_clusters_issue_disjoint_ids() {
    let (pa, pb) = (MemPersist::default(), MemPersist::default());
    let (a, b) = (DatabaseRegistry::new(), DatabaseRegistry::new());
    let (space_a, space_b) = (database_id_space(0xABCD), database_id_space(0x1234));
    for index in 1..=3 {
        let id_a = a.reserve_at_index(index, space_a, &pa).unwrap().unwrap();
        let id_b = b.reserve_at_index(index, space_b, &pb).unwrap().unwrap();
        assert_ne!(id_a, id_b);
        for id in [id_a, id_b] {
            assert!(id.as_u64() > USER_DB_START);
            assert!(id.as_u64() < (1 << 53), "{} is not JSON-exact", id.as_u64());
        }
    }
    assert_eq!(a.current_hwm() >> ID_SPACE_SHIFT, space_a);
    assert_eq!(b.current_hwm() >> ID_SPACE_SHIFT, space_b);
}

#[test]
fn the_id_space_is_never_zero_and_ignores_high_bits() {
    assert_eq!(database_id_space(0), 1);
    assert_eq!(database_id_space(1 << 23), 1);
    assert_eq!(database_id_space(ID_SPACE_MASK), ID_SPACE_MASK);
    assert_eq!(database_id_space(u64::MAX), ID_SPACE_MASK);
}

/// Ids of one space stay consecutive across a restart.
#[test]
fn a_space_continues_past_its_hwm_after_a_restart() {
    let persist = MemPersist::default();
    let space = database_id_space(7);
    let reg = DatabaseRegistry::new();
    let first = reg.reserve_at_index(1, space, &persist).unwrap().unwrap();
    assert_eq!(first.as_u64(), first_id_of_space(space));
    let reg = reopen(&persist);
    let next = reg.reserve_at_index(2, space, &persist).unwrap().unwrap();
    assert_eq!(next.as_u64(), first.as_u64() + 1);
}

/// An hwm past the entry's space keeps rising, so no id is issued twice.
#[test]
fn the_hwm_never_moves_back_into_a_lower_space() {
    let persist = MemPersist::default();
    let reg = DatabaseRegistry::new();
    let high = reg
        .reserve_at_index(1, database_id_space(9), &persist)
        .unwrap()
        .unwrap();
    let low = reg
        .reserve_at_index(2, database_id_space(2), &persist)
        .unwrap()
        .unwrap();
    assert_eq!(low.as_u64(), high.as_u64() + 1);
}

/// A full-log replay after a restart skips every folded reservation and
/// issues fresh ids only for entries past the cursor.
#[test]
fn replay_after_restart_skips_folded_reservations() {
    let persist = MemPersist::default();
    let reg = DatabaseRegistry::new();
    let first = reg.reserve_at_index(4, NO_CLUSTER, &persist).unwrap();
    let second = reg.reserve_at_index(6, NO_CLUSTER, &persist).unwrap();
    assert_eq!(first, Some(DatabaseId::new(USER_DB_START)));
    assert_eq!(second, Some(DatabaseId::new(USER_DB_START + 1)));

    let reg = reopen(&persist);
    assert_eq!(reg.reserve_at_index(4, NO_CLUSTER, &persist).unwrap(), None);
    assert_eq!(reg.reserve_at_index(6, NO_CLUSTER, &persist).unwrap(), None);
    assert_eq!(
        reg.reserve_at_index(11, NO_CLUSTER, &persist).unwrap(),
        Some(DatabaseId::new(USER_DB_START + 2))
    );
}

/// The hwm and cursor survive a reopen of the real catalog.
#[test]
fn catalog_backed_hwm_survives_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("system.redb");
    let before = {
        let catalog = SystemCatalog::open(&path).unwrap();
        let reg = reopen(&catalog);
        reg.reserve_at_index(5, NO_CLUSTER, &catalog).unwrap();
        reg.reserve_at_index(7, NO_CLUSTER, &catalog)
            .unwrap()
            .unwrap()
    };
    let catalog = SystemCatalog::open(&path).unwrap();
    let reg = reopen(&catalog);
    assert_eq!(reg.current_hwm(), before.as_u64());
    assert_eq!(reg.reserve_at_index(7, NO_CLUSTER, &catalog).unwrap(), None);
    let after = reg
        .reserve_at_index(12, NO_CLUSTER, &catalog)
        .unwrap()
        .unwrap();
    assert!(after.as_u64() > before.as_u64());
}

#[test]
fn request_routing_only_completes_waited_requests() {
    let reg = DatabaseRegistry::new();
    let request = reg.begin_request();
    reg.complete_request(request.wrapping_add(1), DatabaseId::new(9));
    reg.complete_request(request, DatabaseId::new(2000));
    assert_eq!(reg.finish_request(request), Some(DatabaseId::new(2000)));
    assert_eq!(reg.finish_request(request), None);
}
