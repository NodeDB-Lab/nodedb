use super::*;

fn parsed(sql: &str) -> (&'static str, usize, String) {
    let parts: Vec<&str> = sql.split_whitespace().collect();
    let (direction, count, name) = parse_fetch(&parts).expect(sql);
    let direction = match direction {
        FetchDirection::Forward => "forward",
        FetchDirection::Backward => "backward",
        FetchDirection::All => "all",
    };
    (direction, count, name)
}

#[test]
fn every_fetch_form_reads_its_direction_count_and_name() {
    for (sql, direction, count) in [
        ("FETCH c", "forward", 1),
        ("FETCH FROM c", "forward", 1),
        ("FETCH NEXT FROM c", "forward", 1),
        ("FETCH NEXT IN c", "forward", 1),
        ("FETCH PRIOR FROM c", "backward", 1),
        ("FETCH 5 FROM c", "forward", 5),
        ("FETCH FORWARD FROM c", "forward", 1),
        ("FETCH FORWARD 3 FROM c", "forward", 3),
        ("FETCH ALL FROM c", "all", 1),
        ("FETCH FORWARD ALL FROM c", "all", 1),
        ("FETCH BACKWARD FROM c", "backward", 1),
        ("FETCH BACKWARD 2 FROM c", "backward", 2),
        ("FETCH BACKWARD ALL FROM c", "backward", usize::MAX),
    ] {
        assert_eq!(parsed(sql), (direction, count, "c".to_string()), "{sql}");
    }
}

#[test]
fn every_move_form_reads_its_direction_count_and_name() {
    for (sql, forward, count) in [
        ("MOVE NEXT IN c", true, 1),
        ("MOVE PRIOR IN c", false, 1),
        ("MOVE 4 IN c", true, 4),
        ("MOVE FORWARD 100 IN c", true, 100),
        ("MOVE FORWARD ALL IN c", true, usize::MAX),
        ("MOVE BACKWARD 2 IN c", false, 2),
        ("MOVE BACKWARD ALL IN c", false, usize::MAX),
        ("MOVE ALL IN c", true, usize::MAX),
    ] {
        let parts: Vec<&str> = sql.split_whitespace().collect();
        let moved = parse_move(&parts).expect(sql);
        assert_eq!(moved, (forward, count, "c".to_string()), "{sql}");
    }
}

#[test]
fn a_bad_count_is_a_syntax_error() {
    for sql in [
        "FETCH x FROM c",
        "FETCH FORWARD -1 FROM c",
        "FETCH NEXT 2 FROM c",
        "MOVE x IN c",
        "MOVE FORWARD -1 IN c",
    ] {
        let parts: Vec<&str> = sql.split_whitespace().collect();
        let Err(PgWireError::UserError(info)) = parse_fetch(&parts) else {
            panic!("{sql} parsed");
        };
        assert_eq!(info.code, "42601", "{sql}");
    }
}
