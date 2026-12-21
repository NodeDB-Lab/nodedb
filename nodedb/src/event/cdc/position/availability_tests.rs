use super::*;

#[test]
fn a_cursor_below_the_floor_misses_events() {
    let floors = AvailabilityFloors::new();
    let floor = CdcOffset::at(0, 101, 0);
    floors.raise(3, floor);
    assert_eq!(floors.misses(3, CdcOffset::ZERO), Some(floor));
    assert_eq!(
        floors.misses(3, CdcOffset::data_event(0, 50, 1)),
        Some(floor)
    );
    // A cursor through entry 100 misses nothing.
    assert_eq!(floors.misses(3, CdcOffset::whole_write(0, 100)), None);
    assert_eq!(floors.misses(3, CdcOffset::data_event(0, 101, 1)), None);
    assert_eq!(floors.misses(4, CdcOffset::ZERO), None);
}

#[test]
fn a_floor_only_rises() {
    let floors = AvailabilityFloors::new();
    floors.raise(1, CdcOffset::at(0, 50, 0));
    floors.raise(1, CdcOffset::at(0, 20, 0));
    assert_eq!(floors.floor(1), Some(CdcOffset::at(0, 50, 0)));
}
