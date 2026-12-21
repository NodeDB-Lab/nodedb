use super::*;

/// 2024-01-01T00:00:00Z.
const JAN_2024: i64 = 1_704_067_200_000;
/// 2024-02-01T00:00:00Z.
const FEB_2024: i64 = 1_706_745_600_000;
/// 2024-03-01T00:00:00Z: 2024 is a leap year, so February has 29 days.
const MAR_2024: i64 = 1_709_251_200_000;
/// 2025-01-01T00:00:00Z.
const JAN_2025: i64 = 1_735_689_600_000;

#[test]
fn a_duration_aligns_to_its_multiples() {
    let hour = PartitionInterval::Duration(3_600_000);
    assert_eq!(
        interval_bounds(&hour, 3_600_000 + 5),
        Some((3_600_000, 7_200_000))
    );
    assert_eq!(interval_bounds(&hour, -1), Some((-3_600_000, 0)));
}

#[test]
fn a_month_starts_on_the_first_of_the_calendar_month() {
    assert_eq!(
        interval_bounds(&PartitionInterval::Month, JAN_2024 + 5 * DAY_MS),
        Some((JAN_2024, FEB_2024))
    );
    assert_eq!(
        interval_bounds(&PartitionInterval::Month, FEB_2024 + 28 * DAY_MS),
        Some((FEB_2024, MAR_2024)),
        "29 February 2024 is in February"
    );
    assert_eq!(
        interval_bounds(&PartitionInterval::Month, MAR_2024 - 1),
        Some((FEB_2024, MAR_2024))
    );
    assert_eq!(
        interval_bounds(&PartitionInterval::Month, MAR_2024),
        Some((MAR_2024, MAR_2024 + 31 * DAY_MS))
    );
}

#[test]
fn december_rolls_into_the_next_year() {
    let dec_2024 = JAN_2025 - 31 * DAY_MS;
    assert_eq!(
        interval_bounds(&PartitionInterval::Month, JAN_2025 - 1),
        Some((dec_2024, JAN_2025))
    );
}

#[test]
fn a_year_starts_on_the_first_of_january() {
    assert_eq!(
        interval_bounds(&PartitionInterval::Year, FEB_2024),
        Some((JAN_2024, JAN_2025))
    );
}

#[test]
fn a_date_before_the_epoch_falls_in_its_own_month() {
    // 1969-12-31T23:59:59.999Z is in December 1969.
    let dec_1969 = -31 * DAY_MS;
    assert_eq!(
        interval_bounds(&PartitionInterval::Month, -1),
        Some((dec_1969, 0))
    );
}

#[test]
fn unbounded_and_auto_never_split() {
    assert_eq!(interval_bounds(&PartitionInterval::Unbounded, 5), None);
    assert_eq!(interval_bounds(&PartitionInterval::Auto, 5), None);
}
