use super::*;

#[test]
fn a_block_statement_reads_the_snapshot_and_pins_under_it() {
    let cut = TxnSnapshotCut {
        ordinal: 1_700_000_000_500 * nodedb_types::NANOS_PER_MS,
        cut_marker: 4,
    };
    let temporal = |system_time| TemporalScope {
        system_time,
        valid_time: nodedb_sql::temporal::ValidTime::Any,
    };
    let live = in_block_temporal(temporal(SystemTimeScope::Current), Some(cut));
    assert_eq!(live.system_time, cut.scope());

    let future = in_block_temporal(
        temporal(SystemTimeScope::AsOf(1_800_000_000_000)),
        Some(cut),
    );
    assert_eq!(
        future.system_time,
        SystemTimeScope::Pinned {
            ordinal: cut.ordinal,
            cut_marker: 4,
        },
        "a time past the snapshot reads at the snapshot"
    );

    let outside = in_block_temporal(temporal(SystemTimeScope::Current), None);
    assert_eq!(outside.system_time, SystemTimeScope::Current);
}

#[test]
fn all_versions_is_refused_on_a_walk() {
    let scope = GraphReadScope {
        system: GraphSystemCut::AllVersions,
        valid_at_ms: None,
        cut_marker: 0,
    };
    assert!(matches!(
        check_walk_scope(&scope),
        Err(crate::Error::BadRequest { .. })
    ));
    assert!(check_walk_scope(&GraphReadScope::default()).is_ok());
}
