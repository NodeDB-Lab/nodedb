use super::*;

fn frame(builder: &mut PageBuilder) -> Vec<u8> {
    let (body, _) = builder.take();
    let mut frame = (body.len() as u32).to_le_bytes().to_vec();
    frame.extend_from_slice(&body);
    frame
}

#[test]
fn entries_round_trip_and_seek_to_the_last_before_a_key() {
    let path = Path::new("p");
    let mut page = PageBuilder::default();
    for (i, key) in [b"b", b"d", b"f"].iter().enumerate() {
        let entry = IndexEntry {
            first_key: *key,
            offset: i as u64 * 10,
            len: 10,
        };
        page.push(path, entry).unwrap();
    }
    let frame = frame(&mut page);
    assert!(page.is_empty());
    let entries = PageEntries::parse(path, &frame).unwrap();
    let all: Vec<u64> = entries.clone().map(|e| e.unwrap().offset).collect();
    assert_eq!(all, vec![0, 10, 20]);
    let first = |key: &[u8]| {
        let mut from = entries.clone().seek_last_before(key).unwrap();
        from.next().unwrap().unwrap().offset
    };
    assert_eq!(first(b"a"), 0);
    assert_eq!(first(b"b"), 0);
    assert_eq!(first(b"c"), 0);
    assert_eq!(first(b"d"), 0);
    assert_eq!(first(b"e"), 10);
    assert_eq!(first(b"z"), 20);
    assert!(PageEntries::parse(path, &frame[..frame.len() - 1]).is_err());
    let mut cut = PageEntries::parse(path, &frame).unwrap();
    cut.body = &cut.body[..cut.body.len() - 1];
    assert_eq!(cut.filter(Result::is_err).count(), 1);
}

#[test]
fn a_page_fills_to_its_byte_cap_and_takes_one_oversized_entry() {
    let path = Path::new("p");
    let mut page = PageBuilder::default();
    let big = vec![7u8; PAGE_BYTES * 2];
    assert!(page.fits(big.len()));
    page.push(
        path,
        IndexEntry {
            first_key: &big,
            offset: 0,
            len: 1,
        },
    )
    .unwrap();
    assert!(!page.fits(1));
}
