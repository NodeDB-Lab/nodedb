use super::*;

#[test]
fn nan_score_is_refused_and_infinities_are_kept() {
    for text in ["nan", "NaN", "-nan", "x", ""] {
        assert!(parse_score(text).is_err(), "{text}");
    }
    assert_eq!(parse_score("inf").ok(), Some(f64::INFINITY));
    assert_eq!(parse_score("-inf").ok(), Some(f64::NEG_INFINITY));
    assert_eq!(parse_score("1.5").ok(), Some(1.5));
}

#[test]
fn non_integer_range_bound_is_refused() {
    let cmd = |a: &[&[u8]]| RespCommand {
        name: "ZRANGE".to_string(),
        args: a.iter().map(|x| x.to_vec()).collect(),
    };
    assert!(parse_range(&cmd(&[b"x", b"1"])).is_err());
    assert!(parse_range(&cmd(&[b"0", b"y"])).is_err());
    assert_eq!(parse_range(&cmd(&[b"0", b"-1"])).ok(), Some((0, -1)));
}

#[test]
fn non_utf8_member_is_refused() {
    assert!(utf8_member(&[0xff, 0xfe], "zadd").is_err());
    assert_eq!(utf8_member(b"m", "zadd").ok().as_deref(), Some("m"));
}

#[test]
fn entry_keeps_an_infinite_score_and_the_member() {
    let bytes = encode_entry(f64::INFINITY, "m").expect("encode");
    let nodedb_types::Value::Object(fields) =
        nodedb_types::value_from_msgpack(&bytes).expect("decode")
    else {
        panic!("entry is not a map");
    };
    assert_eq!(
        fields.get("score"),
        Some(&nodedb_types::Value::Float(f64::INFINITY))
    );
    assert_eq!(
        fields.get("member"),
        Some(&nodedb_types::Value::String("m".to_string()))
    );
}

#[test]
fn large_stop_saturates() {
    assert_eq!(top_k_for_range(0, 0), 1);
    assert_eq!(top_k_for_range(0, -1), u32::MAX);
    assert_eq!(top_k_for_range(-2, 1), u32::MAX);
    for stop in [
        i64::from(u32::MAX) - 1,
        i64::from(u32::MAX),
        i64::from(u32::MAX) + 1,
        i64::MAX,
    ] {
        assert_eq!(top_k_for_range(0, stop), u32::MAX);
    }
}
