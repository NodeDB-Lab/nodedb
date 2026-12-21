use super::*;

/// 2024-03-15T14:30:00Z, the instant every case below resolves to.
const REFERENCE_MICROS: u64 = 1_710_513_000_000_000;

#[test]
fn rfc3339_utc_resolves() {
    assert_eq!(
        parse_utc_timestamp("2024-03-15T14:30:00Z").unwrap(),
        REFERENCE_MICROS
    );
}

#[test]
fn an_offset_shifts_the_instant_instead_of_being_ignored() {
    // 19:30+05:00 is the same instant as 14:30Z. Reading the offset as UTC
    // would land five hours late.
    assert_eq!(
        parse_utc_timestamp("2024-03-15T19:30:00+05:00").unwrap(),
        REFERENCE_MICROS
    );
}

#[test]
fn an_instant_with_no_offset_is_utc() {
    assert_eq!(
        parse_utc_timestamp("2024-03-15T14:30:00").unwrap(),
        REFERENCE_MICROS
    );
}

#[test]
fn seconds_millis_and_micros_all_resolve_to_one_instant() {
    for input in ["1710513000", "1710513000000", "1710513000000000"] {
        assert_eq!(
            parse_utc_timestamp(input).unwrap(),
            REFERENCE_MICROS,
            "{input} must resolve to the same instant"
        );
    }
}

#[test]
fn an_impossible_date_is_refused() {
    // Both parse under hand-rolled month arithmetic: month 13 falls through
    // to January, and February never checks its own length.
    for input in ["2024-13-01T00:00:00Z", "2024-02-31T00:00:00Z"] {
        assert!(
            parse_utc_timestamp(input).is_err(),
            "{input} names no instant and must be refused"
        );
    }
}

#[test]
fn a_pre_epoch_instant_is_refused() {
    // Subtracting 1970 from an earlier year underflows an unsigned year.
    assert!(parse_utc_timestamp("1969-01-01T00:00:00Z").is_err());
}

#[test]
fn a_multibyte_input_is_refused_without_panicking() {
    // Byte-slicing the first ten bytes splits this input mid-character.
    assert!(parse_utc_timestamp("2024-03-1\u{e9}T14:30:00Z").is_err());
    assert!(parse_utc_timestamp("\u{4e00}\u{4e8c}\u{4e09}T14:30:00Z").is_err());
}

#[test]
fn an_ambiguous_small_integer_is_refused() {
    // 1000 reads as seconds or milliseconds with equal warrant.
    assert!(parse_utc_timestamp("1000").is_err());
}

#[test]
fn an_integer_past_the_year_2100_is_refused() {
    assert!(parse_utc_timestamp("9999999999999999999").is_err());
}

/// Feeds `(first_lsn, last_lsn)` segments until covered. An uncovered
/// walk names what the first unfed segment leaves missing.
fn walk(start: u64, target: u64, segments: &[(u64, Option<u64>)]) -> Result<(), CoverageError> {
    let mut coverage = WalCoverage::new(start, target);
    for &(first, last) in segments {
        if first > target {
            return Err(coverage.missing(Some(first)));
        }
        if coverage.feed(first, last)? == CoverageStep::Covered {
            return Ok(());
        }
    }
    Err(coverage.missing(None))
}

#[test]
fn contiguous_segments_cover_the_target() {
    let segments = [(1, Some(10)), (11, Some(20)), (21, Some(30))];
    assert_eq!(walk(5, 25, &segments), Ok(()));
    assert_eq!(walk(11, 20, &segments), Ok(()));
}

#[test]
fn a_missing_segment_names_the_missing_range() {
    let segments = [(1, Some(10)), (11, Some(20)), (31, Some(40))];
    assert_eq!(
        walk(5, 35, &segments),
        Err(CoverageError::Gap {
            from: 21,
            to: 30,
            replay_start: 5,
            target: 35
        })
    );
}

#[test]
fn a_target_inside_the_gap_names_the_range_up_to_the_target() {
    let segments = [(1, Some(10)), (31, Some(40))];
    assert_eq!(
        walk(5, 25, &segments),
        Err(CoverageError::Gap {
            from: 11,
            to: 25,
            replay_start: 5,
            target: 25
        })
    );
}

#[test]
fn an_archive_starting_above_the_replay_start_is_a_gap() {
    assert_eq!(
        walk(5, 25, &[(20, Some(30))]),
        Err(CoverageError::Gap {
            from: 5,
            to: 19,
            replay_start: 5,
            target: 25
        })
    );
}

#[test]
fn an_archive_ending_below_the_target_is_refused() {
    assert_eq!(
        walk(5, 15, &[(1, Some(10))]),
        Err(CoverageError::EndsBeforeTarget {
            archived_through: 10,
            target: 15
        })
    );
}

#[test]
fn an_empty_segment_holds_no_lsn() {
    assert_eq!(
        walk(5, 12, &[(1, Some(10)), (11, None)]),
        Err(CoverageError::EndsBeforeTarget {
            archived_through: 10,
            target: 12
        })
    );
}

#[test]
fn junk_is_refused() {
    for input in ["", "not-a-time", "2024-03-15"] {
        assert!(
            parse_utc_timestamp(input).is_err(),
            "{input} must be refused"
        );
    }
}
