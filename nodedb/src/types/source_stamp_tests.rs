use super::*;

#[test]
fn a_document_stamp_and_nil_round_trip() {
    let stamp = DocVersionStamp {
        sys_from: 1_700_000_000_000_000_001,
        valid_from_ms: i64::MIN,
        valid_until_ms: i64::MAX,
    };
    let mut buf = Vec::new();
    DocVersionStamp::write(Some(&stamp), &mut buf);
    DocVersionStamp::write(None, &mut buf);
    let mut off = 0;
    assert_eq!(DocVersionStamp::read(&buf, &mut off), Some(Some(stamp)));
    assert_eq!(DocVersionStamp::read(&buf, &mut off), Some(None));
    assert_eq!(off, buf.len());
}

#[test]
fn a_kv_stamp_round_trips() {
    let stamp = KvVersionStamp {
        sys_from: 42,
        expire_at_ms: 9_000,
    };
    let mut buf = Vec::new();
    stamp.write(&mut buf);
    let mut off = 0;
    assert_eq!(KvVersionStamp::read(&buf, &mut off), Some(stamp));
    assert_eq!(off, buf.len());
}
