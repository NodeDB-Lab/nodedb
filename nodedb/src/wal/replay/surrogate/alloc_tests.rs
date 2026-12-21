use std::sync::{Arc, RwLock};

use nodedb_types::Surrogate;

use super::*;
use crate::control::surrogate::{SurrogateRegistry, SurrogateRegistryMode};

#[test]
fn alloc_advances_registry() {
    let reg: SurrogateRegistryHandle = Arc::new(RwLock::new(SurrogateRegistry::new()));
    let payload = SurrogateAllocPayload::new(42).to_bytes();
    apply_surrogate_alloc(&payload, &reg).unwrap();
    let next = reg.read().unwrap().current_hwm();
    assert_eq!(next, 42);
}

#[test]
fn alloc_below_current_hwm_is_noop() {
    let reg: SurrogateRegistryHandle =
        Arc::new(RwLock::new(SurrogateRegistry::from_persisted_hwm(100)));
    let payload = SurrogateAllocPayload::new(50).to_bytes();
    apply_surrogate_alloc(&payload, &reg).unwrap();
    assert_eq!(reg.read().unwrap().current_hwm(), 100);
}

#[test]
fn alloc_idempotent_at_same_hwm() {
    let reg: SurrogateRegistryHandle =
        Arc::new(RwLock::new(SurrogateRegistry::from_persisted_hwm(7)));
    let payload = SurrogateAllocPayload::new(7).to_bytes();
    apply_surrogate_alloc(&payload, &reg).unwrap();
    let guard = reg.read().unwrap();
    let SurrogateRegistryMode::Local(local) = guard.mode() else {
        panic!("expected Local mode");
    };
    let s = local.alloc_one().unwrap();
    assert_eq!(s, Surrogate::new(8));
}
