use super::*;

fn ranked(score: Option<f64>, seq: u64, ascending: bool, nulls_first: bool) -> Ranked {
    Ranked {
        score,
        seq,
        direction: Direction {
            ascending,
            nulls_first,
        },
        row: DocumentRow {
            id: seq.to_string(),
            data: nodedb_types::Value::Null,
        },
    }
}

#[test]
fn descending_puts_higher_scores_first_and_nulls_where_asked() {
    let high = ranked(Some(2.0), 0, false, true);
    let low = ranked(Some(1.0), 1, false, true);
    let null = ranked(None, 2, false, true);
    assert_eq!(high.output_cmp(&low), Ordering::Less);
    assert_eq!(null.output_cmp(&high), Ordering::Less, "NULLS FIRST");

    let null_last = ranked(None, 2, false, false);
    let high_last = ranked(Some(2.0), 0, false, false);
    assert_eq!(null_last.output_cmp(&high_last), Ordering::Greater);
}

#[test]
fn ascending_puts_lower_scores_first() {
    let low = ranked(Some(1.0), 1, true, false);
    let high = ranked(Some(2.0), 0, true, false);
    assert_eq!(low.output_cmp(&high), Ordering::Less);
}

#[test]
fn ties_keep_arrival_order() {
    let first = ranked(Some(1.0), 0, false, false);
    let second = ranked(Some(1.0), 1, false, false);
    assert_eq!(first.output_cmp(&second), Ordering::Less);
}
