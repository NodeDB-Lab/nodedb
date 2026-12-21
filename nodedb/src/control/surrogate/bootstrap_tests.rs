use std::sync::Arc;

use nodedb_types::Surrogate;

use super::super::persist::SystemCatalogHwm;
use super::*;
use crate::control::security::catalog::SystemCatalog;

/// `bootstrap_registry` always returns `Local` mode; unwrap it for tests.
fn local_alloc_one(reg: &SurrogateRegistry) -> Surrogate {
    let SurrogateRegistryMode::Local(local) = reg.mode() else {
        panic!("bootstrap_registry must return Local mode");
    };
    local.alloc_one().unwrap()
}

fn local_alloc(reg: &SurrogateRegistry, n: u32) {
    let SurrogateRegistryMode::Local(local) = reg.mode() else {
        panic!("bootstrap_registry must return Local mode");
    };
    local.alloc(n).unwrap();
}

#[test]
fn fresh_database_starts_at_one() {
    let dir = tempfile::tempdir().unwrap();
    let catalog = Arc::new(SystemCatalog::open(&dir.path().join("system.redb")).unwrap());
    let persist = SystemCatalogHwm::new(catalog);
    let reg = bootstrap_registry(&persist).unwrap();
    assert_eq!(local_alloc_one(&reg), Surrogate::new(1));
}

#[test]
fn restart_round_trip_via_catalog() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("system.redb");

    // First boot: allocate 5000, flush.
    {
        let catalog = Arc::new(SystemCatalog::open(&path).unwrap());
        let persist = SystemCatalogHwm::new(catalog);
        let reg = bootstrap_registry(&persist).unwrap();
        local_alloc(&reg, 5000);
        assert_eq!(reg.current_hwm(), 5000);
        reg.flush(&persist).unwrap();
    }

    // Restart: registry seeds past hwm; first alloc = 5001.
    {
        let catalog = Arc::new(SystemCatalog::open(&path).unwrap());
        let persist = SystemCatalogHwm::new(catalog);
        let reg = bootstrap_registry(&persist).unwrap();
        assert_eq!(local_alloc_one(&reg), Surrogate::new(5001));
    }
}

#[test]
fn wal_record_round_trip_restores_hwm() {
    // Round-trip: encode SurrogateAlloc payload, decode, feed into a
    // bootstrapped registry. Mirrors the S2 replay path that S0
    // reserves the record kind for.
    use nodedb_wal::record::SurrogateAllocPayload;

    let payload = SurrogateAllocPayload::new(9_999);
    let bytes = payload.to_bytes();
    let decoded = SurrogateAllocPayload::from_bytes(&bytes).unwrap();
    assert_eq!(decoded.hi, 9_999);

    // Simulate replay by seeding the persist layer with the decoded hi.
    struct ReplayPersist(u32);
    impl SurrogateHwmPersist for ReplayPersist {
        fn checkpoint(&self, _: u32) -> crate::Result<()> {
            Ok(())
        }
        fn load(&self) -> crate::Result<u32> {
            Ok(self.0)
        }
    }

    let reg = bootstrap_registry(&ReplayPersist(decoded.hi)).unwrap();
    assert_eq!(local_alloc_one(&reg), Surrogate::new(10_000));
}
