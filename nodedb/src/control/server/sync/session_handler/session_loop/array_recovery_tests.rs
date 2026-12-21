use nodedb_array::sync::hlc::Hlc;
use nodedb_array::sync::replica_id::ReplicaId;

use super::*;

fn recovery(array: &str, ms: u64) -> ArrayRecovery {
    ArrayRecovery {
        array: array.into(),
        from_hlc: Hlc::new(ms, 0, ReplicaId::new(1)).expect("valid HLC"),
    }
}

#[test]
fn an_array_owed_twice_starts_at_the_lower_hlc() {
    let mut owed = Vec::new();
    owe(&mut owed, recovery("a", 50));
    owe(&mut owed, recovery("a", 20));
    owe(&mut owed, recovery("a", 80));
    owe(&mut owed, recovery("b", 10));
    assert_eq!(owed, vec![recovery("a", 20), recovery("b", 10)]);
}
