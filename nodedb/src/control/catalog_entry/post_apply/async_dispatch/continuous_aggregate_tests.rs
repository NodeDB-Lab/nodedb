use super::*;

/// The fan-out carries the aggregate's own database, so an aggregate in
/// one database never registers in another's per-core manager map.
#[test]
fn the_fanout_carries_the_aggregates_own_database() {
    let fanout = fanout_for(7, 3, "hourly");
    assert_eq!(fanout.database_id, 7);
    assert_eq!(fanout.tenant_id, 3);
    assert_eq!(fanout.detail, "hourly");
    assert_eq!(fanout.collection, CAGG_SENTINEL_COLLECTION);
}
