use super::*;

/// A line without a timestamp takes the batch default. One that carries
/// its own keeps it byte for byte.
#[test]
fn stamping_fills_only_the_lines_that_carry_no_timestamp() {
    let text = "cpu,owner=alice value=1i\ncpu,owner=alice value=2i 1700000000000000000\n";
    let batch = ParsedTsBatch::parse(text).expect("parse");
    assert_eq!(
        batch.stamp_timestamps(7),
        vec![
            "cpu,owner=alice value=1i 7000000".to_string(),
            "cpu,owner=alice value=2i 1700000000000000000".to_string(),
        ]
    );
}

/// A malformed line is reported, so it is never stamped or passed on.
#[test]
fn a_malformed_line_is_reported() {
    assert!(ParsedTsBatch::parse("cpu\n").is_err());
}

/// Blank and comment lines are dropped, and the rest are trimmed. Each
/// row keeps its own timestamp across the dropped lines.
#[test]
fn stamping_matches_each_physical_line_to_its_parse() {
    let text = "  cpu v=1i 5\r\n\n# note\ncpu v=2i\r\n   \n  # indented note\ncpu v=3i 9\n";
    let batch = ParsedTsBatch::parse(text).expect("parse");
    assert_eq!(batch.lines().len(), 3);
    let stamped = batch.stamp_timestamps(1);
    assert_eq!(
        stamped,
        vec![
            "cpu v=1i 5".to_string(),
            "cpu v=2i 1000000".to_string(),
            "cpu v=3i 9".to_string(),
        ]
    );
    assert_eq!(stamped.len(), batch.lines().len());
}

/// A batch of comments alone holds no row.
#[test]
fn a_batch_of_comments_stamps_no_line() {
    let batch = ParsedTsBatch::parse("# one\n  # two\n").expect("parse");
    assert!(batch.lines().is_empty());
    assert!(batch.stamp_timestamps(1).is_empty());
}
