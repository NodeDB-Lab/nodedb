use super::*;

fn temporal(system_time: SystemTimeScope, valid_time: ValidTime) -> TemporalScope {
    TemporalScope {
        system_time,
        valid_time,
    }
}

#[test]
fn a_system_time_passes_through() {
    for scope in [
        SystemTimeScope::Current,
        SystemTimeScope::AsOf(5),
        SystemTimeScope::Pinned {
            ordinal: 9,
            cut_marker: 1,
        },
        SystemTimeScope::TxnSnapshot {
            ordinal: 9,
            cut_marker: 1,
        },
    ] {
        assert_eq!(
            search_system_time(&temporal(scope, ValidTime::Any), "c", "vector search")
                .expect("a system time reads"),
            scope
        );
    }
}

#[test]
fn valid_time_and_all_versions_are_refused() {
    assert!(matches!(
        search_system_time(
            &temporal(SystemTimeScope::Current, ValidTime::At(3)),
            "c",
            "text search"
        ),
        Err(crate::Error::PlanError { .. })
    ));
    assert!(matches!(
        search_system_time(
            &temporal(SystemTimeScope::AllVersions, ValidTime::Any),
            "c",
            "spatial scan"
        ),
        Err(crate::Error::PlanError { .. })
    ));
}
