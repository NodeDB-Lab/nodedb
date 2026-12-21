use super::*;

#[test]
fn serialize_simple_string() {
    assert_eq!(RespValue::ok().to_bytes(), b"+OK\r\n");
}

#[test]
fn serialize_error() {
    assert_eq!(
        RespValue::err("ERR unknown command").to_bytes(),
        b"-ERR unknown command\r\n"
    );
}

/// A `BUSY` reply counts once under `resp`, nested replies included.
/// Another error reply does not count.
#[test]
fn a_busy_reply_counts_under_resp() {
    use crate::control::metrics::{OverloadProtocol, overload_responses};
    let before = overload_responses().sent(OverloadProtocol::Resp);
    let busy = RespValue::from_error(&crate::Error::DispatchCapacity {
        scope: crate::DispatchCapacityScope::QueueFull {
            core_id: 0,
            capacity: 4,
        },
    });

    let _ = busy.to_bytes();
    assert_eq!(
        overload_responses().sent(OverloadProtocol::Resp),
        before + 1
    );

    let _ = RespValue::array(vec![busy, RespValue::err("ERR unknown command")]).to_bytes();
    assert_eq!(
        overload_responses().sent(OverloadProtocol::Resp),
        before + 2
    );
}

#[test]
fn serialize_integer() {
    assert_eq!(RespValue::integer(42).to_bytes(), b":42\r\n");
    assert_eq!(RespValue::integer(-1).to_bytes(), b":-1\r\n");
}

#[test]
fn serialize_bulk_string() {
    assert_eq!(RespValue::bulk_str("hello").to_bytes(), b"$5\r\nhello\r\n");
    assert_eq!(RespValue::nil().to_bytes(), b"$-1\r\n");
}

#[test]
fn serialize_array() {
    let arr = RespValue::array(vec![
        RespValue::bulk_str("SET"),
        RespValue::bulk_str("key"),
        RespValue::bulk_str("value"),
    ]);
    assert_eq!(
        arr.to_bytes(),
        b"*3\r\n$3\r\nSET\r\n$3\r\nkey\r\n$5\r\nvalue\r\n"
    );
}

#[test]
fn parse_bulk_string_array() {
    let mut parser = RespParser::new();
    parser.feed(b"*2\r\n$3\r\nGET\r\n$5\r\nmykey\r\n").unwrap();

    let result = parser.try_parse().unwrap().unwrap();
    match result {
        RespValue::Array(Some(items)) => {
            assert_eq!(items.len(), 2);
            assert_eq!(items[0], RespValue::bulk(b"GET".to_vec()));
            assert_eq!(items[1], RespValue::bulk(b"mykey".to_vec()));
        }
        other => panic!("expected array, got {other:?}"),
    }
}

#[test]
fn parse_inline_command() {
    let mut parser = RespParser::new();
    parser.feed(b"PING\r\n").unwrap();

    let result = parser.try_parse().unwrap().unwrap();
    match result {
        RespValue::Array(Some(items)) => {
            assert_eq!(items.len(), 1);
            assert_eq!(items[0], RespValue::bulk(b"PING".to_vec()));
        }
        other => panic!("expected array, got {other:?}"),
    }
}

#[test]
fn rejects_invalid_utf8_simple_string() {
    let mut parser = RespParser::new();
    parser.feed(b"+\xff\r\n").unwrap();

    assert!(parser.try_parse().is_err());
}

#[test]
fn rejects_invalid_utf8_error_string() {
    let mut parser = RespParser::new();
    parser.feed(b"-\xff\r\n").unwrap();

    assert!(parser.try_parse().is_err());
}

#[test]
fn rejects_invalid_utf8_inline_command() {
    let mut parser = RespParser::new();
    parser.feed(b"PING \xff\r\n").unwrap();

    assert!(parser.try_parse().is_err());
}

#[test]
fn rejects_bulk_string_without_trailing_crlf() {
    let mut parser = RespParser::new();
    parser.feed(b"$3\r\nabcXX").unwrap();

    assert!(parser.try_parse().is_err());
}

#[test]
fn rejects_invalid_bulk_delimiter_without_desynchronizing_pipeline() {
    let frame = b"$3\r\nabcXX+OK\r\n";
    let mut parser = RespParser::new();
    parser.feed(frame).unwrap();

    assert!(parser.try_parse().is_err());
    assert_eq!(parser.buffered(), frame.len());
}

#[test]
fn parse_set_command() {
    let mut parser = RespParser::new();
    parser
        .feed(b"*3\r\n$3\r\nSET\r\n$3\r\nfoo\r\n$3\r\nbar\r\n")
        .unwrap();

    let result = parser.try_parse().unwrap().unwrap();
    match result {
        RespValue::Array(Some(items)) => {
            assert_eq!(items.len(), 3);
        }
        other => panic!("expected array, got {other:?}"),
    }
}

#[test]
fn rejects_declared_oversized_bulk_and_array() {
    let mut bulk_parser = RespParser::new();
    bulk_parser
        .feed(format!("${}\r\n", MAX_BULK_STRING_BYTES + 1).as_bytes())
        .unwrap();
    assert!(bulk_parser.try_parse().is_err());

    let mut array_parser = RespParser::new();
    array_parser
        .feed(format!("*{}\r\n", MAX_ARRAY_CARDINALITY + 1).as_bytes())
        .unwrap();
    assert!(array_parser.try_parse().is_err());
}

#[test]
fn rejects_chunked_total_frame_overflow() {
    let mut parser = RespParser::new();
    parser.feed(&vec![b'x'; MAX_RESP_FRAME_BYTES - 1]).unwrap();
    parser.feed(b"x").unwrap();
    assert_eq!(parser.buffered(), MAX_RESP_FRAME_BYTES);
    assert!(parser.feed(b"x").is_err());
}

#[test]
fn rejects_oversized_inline_command_without_newline() {
    let mut parser = RespParser::new();
    parser
        .feed(&vec![b'x'; MAX_INLINE_COMMAND_BYTES + 1])
        .unwrap();
    assert!(parser.try_parse().is_err());
}

#[test]
fn rejects_excessive_array_nesting() {
    let mut frame = Vec::new();
    for _ in 0..=MAX_NESTING_DEPTH {
        frame.extend_from_slice(b"*1\r\n");
    }
    frame.extend_from_slice(b"+ok\r\n");

    let mut parser = RespParser::new();
    parser.feed(&frame).unwrap();
    assert!(parser.try_parse().is_err());
}

#[test]
fn rejects_arithmetic_hostile_declarations() {
    for declaration in [
        b"$9223372036854775807\r\n".as_slice(),
        b"*9223372036854775807\r\n",
    ] {
        let mut parser = RespParser::new();
        parser.feed(declaration).unwrap();
        assert!(parser.try_parse().is_err());
    }
}

#[test]
fn parse_incomplete_returns_none() {
    let mut parser = RespParser::new();
    parser.feed(b"*2\r\n$3\r\nGET\r\n$5\r\nmy").unwrap(); // Incomplete.

    assert!(parser.try_parse().unwrap().is_none());

    // Feed the rest.
    parser.feed(b"key\r\n").unwrap();
    assert!(parser.try_parse().unwrap().is_some());
}

#[test]
fn parse_nil_bulk_string() {
    let mut parser = RespParser::new();
    parser.feed(b"$-1\r\n").unwrap();

    let result = parser.try_parse().unwrap().unwrap();
    assert_eq!(result, RespValue::nil());
}

#[test]
fn parse_multiple_commands() {
    let mut parser = RespParser::new();
    parser
        .feed(b"*1\r\n$4\r\nPING\r\n*2\r\n$3\r\nGET\r\n$1\r\na\r\n")
        .unwrap();

    let first = parser.try_parse().unwrap().unwrap();
    assert!(matches!(first, RespValue::Array(Some(ref v)) if v.len() == 1));

    let second = parser.try_parse().unwrap().unwrap();
    assert!(matches!(second, RespValue::Array(Some(ref v)) if v.len() == 2));
}

#[test]
fn roundtrip() {
    let values = vec![
        RespValue::ok(),
        RespValue::err("ERR test"),
        RespValue::integer(99),
        RespValue::bulk_str("hello"),
        RespValue::nil(),
        RespValue::array(vec![RespValue::bulk_str("a"), RespValue::integer(1)]),
    ];

    for original in &values {
        let bytes = original.to_bytes();
        let mut parser = RespParser::new();
        parser.feed(&bytes).unwrap();
        let parsed = parser.try_parse().unwrap().unwrap();
        assert_eq!(&parsed, original, "roundtrip failed for {original:?}");
    }
}
