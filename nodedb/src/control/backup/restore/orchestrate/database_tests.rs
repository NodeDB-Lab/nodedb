use super::*;

/// A capture's writes take the one source a bootstrapping mirror's gates
/// admit, and their mark carries it to the Calvin commit.
#[test]
fn a_mirror_capture_marks_its_writes_as_a_followers() {
    let target = mirror_capture_target(DatabaseId::new(7));
    assert_eq!(target.dest, DatabaseId::new(7));
    assert_eq!(target.event_source, crate::event::EventSource::RaftFollower);
    assert_eq!(
        target.mark().event_source,
        crate::event::EventSource::RaftFollower
    );
}
