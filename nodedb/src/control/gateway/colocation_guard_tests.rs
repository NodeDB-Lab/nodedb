use super::*;

/// Brute-force a collection name whose vShard maps to `core` under `router`.
fn collection_on_core(router: &VShardRouter, core: usize) -> String {
    for i in 0u64.. {
        let name = format!("col_{i}");
        if owning_core(router, DatabaseId::DEFAULT, &name) == Some(core) {
            return name;
        }
    }
    unreachable!("router covers all cores")
}

#[test]
fn single_core_never_diverges() {
    // Single-core node: every vShard maps to core 0, so ANY two collections
    // are co-resident and the guard must never fire.
    let router = VShardRouter::round_robin(1);
    for i in 0u64..64 {
        for j in 0u64..64 {
            let a = format!("col_{i}");
            let b = format!("col_{j}");
            assert!(
                !cores_diverge(&router, DatabaseId::DEFAULT, &a, &b),
                "single-core node must treat all collections as co-resident ({a}, {b})"
            );
        }
    }
}

#[test]
fn same_core_does_not_diverge() {
    let router = VShardRouter::round_robin(4);
    let a = collection_on_core(&router, 2);
    // A collection trivially shares a core with itself.
    assert!(!cores_diverge(&router, DatabaseId::DEFAULT, &a, &a));
}

#[test]
fn different_cores_diverge() {
    let router = VShardRouter::round_robin(4);
    let a = collection_on_core(&router, 0);
    let b = collection_on_core(&router, 1);
    assert_ne!(a, b);
    assert!(
        cores_diverge(&router, DatabaseId::DEFAULT, &a, &b),
        "collections on cores 0 and 1 must be reported as divergent"
    );
}
