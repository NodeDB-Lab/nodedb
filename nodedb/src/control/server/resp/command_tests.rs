use super::*;

#[test]
fn parse_get_command() {
    let value = RespValue::array(vec![
        RespValue::bulk_str("get"),
        RespValue::bulk_str("mykey"),
    ]);
    let cmd = RespCommand::parse(&value).unwrap();
    assert_eq!(cmd.name, "GET");
    assert_eq!(cmd.arg(0), Some(b"mykey".as_slice()));
    assert_eq!(cmd.argc(), 1);
}

#[test]
fn parse_set_with_ex() {
    let value = RespValue::array(vec![
        RespValue::bulk_str("SET"),
        RespValue::bulk_str("key"),
        RespValue::bulk_str("value"),
        RespValue::bulk_str("EX"),
        RespValue::bulk_str("60"),
    ]);
    let cmd = RespCommand::parse(&value).unwrap();
    assert_eq!(cmd.name, "SET");
    assert_eq!(cmd.argc(), 4);
    assert_eq!(cmd.arg_str(2), Some("EX"));
    assert_eq!(cmd.arg_i64(3), Some(60));
}

#[test]
fn parse_empty_array_returns_none() {
    let value = RespValue::array(vec![]);
    assert!(RespCommand::parse(&value).is_none());
}

#[test]
fn parse_non_array_returns_none() {
    let value = RespValue::ok();
    assert!(RespCommand::parse(&value).is_none());
}

#[test]
fn rejects_invalid_utf8_or_non_ascii_command_name() {
    for name in [vec![b'G', b'E', 0xff], "GÉT".as_bytes().to_vec()] {
        let value = RespValue::array(vec![RespValue::bulk(name)]);
        assert!(RespCommand::parse(&value).is_none());
    }
}

#[test]
fn rejects_mixed_type_or_nil_arguments() {
    for argument in [
        RespValue::integer(1),
        RespValue::array(vec![RespValue::bulk_str("nested")]),
        RespValue::nil(),
    ] {
        let value = RespValue::array(vec![RespValue::bulk_str("GET"), argument]);
        assert!(RespCommand::parse(&value).is_none());
    }
}
