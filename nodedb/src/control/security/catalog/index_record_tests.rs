use super::*;

/// Each kind files ownership under its own `object_type`.
#[test]
fn owner_object_types_are_distinct() {
    for (i, a) in IndexKind::ALL.into_iter().enumerate() {
        for b in IndexKind::ALL.into_iter().skip(i + 1) {
            assert_ne!(a.owner_object_type(), b.owner_object_type());
        }
    }
}

#[test]
fn drop_keywords_round_trip_case_insensitively() {
    for kind in IndexKind::ALL {
        let Some(keyword) = kind.drop_keyword() else {
            continue;
        };
        assert_eq!(IndexKind::from_drop_keyword(keyword), Some(kind));
        assert_eq!(
            IndexKind::from_drop_keyword(&keyword.to_lowercase()),
            Some(kind)
        );
    }
    assert_eq!(IndexKind::from_drop_keyword("NOSUCH"), None);
}

#[test]
fn display_types_are_distinct() {
    let mut seen = std::collections::HashSet::new();
    for kind in IndexKind::ALL {
        assert!(
            seen.insert(kind.display_type()),
            "duplicate display type for {kind:?}"
        );
    }
}
