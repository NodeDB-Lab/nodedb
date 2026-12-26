// SPDX-License-Identifier: BUSL-1.1

use nodedb_cluster::GroupCoverage;

use super::fallback_event_coverage;

#[test]
fn fallback_replaces_stale_max_with_zero_for_newly_hosted_group() {
    let previous = vec![GroupCoverage {
        group_id: 2,
        through: u64::MAX,
    }];
    let raw = vec![GroupCoverage {
        group_id: 2,
        through: 42,
    }];

    assert_eq!(
        fallback_event_coverage(&previous, &raw),
        vec![GroupCoverage {
            group_id: 2,
            through: 0,
        }]
    );
}

#[test]
fn fallback_caps_previous_at_raw_and_preserves_unhosted_max() {
    let previous = vec![
        GroupCoverage {
            group_id: 2,
            through: 10,
        },
        GroupCoverage {
            group_id: 3,
            through: 30,
        },
        GroupCoverage {
            group_id: 4,
            through: 15,
        },
    ];
    let raw = vec![
        GroupCoverage {
            group_id: 2,
            through: 25,
        },
        GroupCoverage {
            group_id: 3,
            through: 20,
        },
        GroupCoverage {
            group_id: 4,
            through: u64::MAX,
        },
        GroupCoverage {
            group_id: 5,
            through: 7,
        },
    ];

    assert_eq!(
        fallback_event_coverage(&previous, &raw),
        vec![
            GroupCoverage {
                group_id: 2,
                through: 10,
            },
            GroupCoverage {
                group_id: 3,
                through: 20,
            },
            GroupCoverage {
                group_id: 4,
                through: u64::MAX,
            },
            GroupCoverage {
                group_id: 5,
                through: 0,
            },
        ]
    );
}
