use super::*;
use nodedb_array::sync::replica_id::ReplicaId;

fn hlc(ms: u64) -> Hlc {
    Hlc::new(ms, 0, ReplicaId::new(1)).unwrap()
}

#[test]
fn should_send_above_watermark() {
    assert!(should_send(hlc(10), Hlc::ZERO));
    assert!(should_send(hlc(20), hlc(10)));
}

#[test]
fn should_not_send_at_or_below_watermark() {
    assert!(!should_send(hlc(10), hlc(10)));
    assert!(!should_send(hlc(5), hlc(10)));
    assert!(!should_send(Hlc::ZERO, Hlc::ZERO));
}
