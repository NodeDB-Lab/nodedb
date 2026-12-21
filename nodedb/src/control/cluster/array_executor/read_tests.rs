use super::*;

#[test]
fn split_empty_payload_returns_empty() {
    let rows = split_msgpack_array_rows(&[]).unwrap();
    assert!(rows.is_empty());
}

#[test]
fn split_fixarray_zero_elements() {
    // fixarray with 0 elements = 0x90
    let rows = split_msgpack_array_rows(&[0x90]).unwrap();
    assert!(rows.is_empty());
}

#[test]
fn split_fixarray_two_nil_elements() {
    // fixarray with 2 elements, each nil (0xc0)
    let payload = [0x92, 0xc0, 0xc0];
    let rows = split_msgpack_array_rows(&payload).unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0], &[0xc0]);
    assert_eq!(rows[1], &[0xc0]);
}

#[test]
fn collect_surrogate_bitmap_empty_payload() {
    let bytes = collect_surrogate_bitmap(&[]).unwrap();
    // Deserialize and confirm empty.
    let bm: SurrogateBitmap = zerompk::from_msgpack(&bytes).unwrap();
    assert!(bm.is_empty());
}

#[test]
fn collect_surrogate_bitmap_with_entries() {
    // Build a fake payload: fixarray[2], each element is a fixmap{id->str, data->fixmap{}}
    // Row format: 0x82 (fixmap 2 entries)
    //   "id" -> "0000001a"
    //   "data" -> 0x80 (empty fixmap)
    fn encode_row(hex: &str) -> Vec<u8> {
        let mut v = vec![0x82u8]; // fixmap 2 entries
        // "id" key
        v.push(0xa2);
        v.extend_from_slice(b"id");
        // hex value as fixstr
        let hb = hex.as_bytes();
        v.push(0xa0 | hb.len() as u8);
        v.extend_from_slice(hb);
        // "data" key
        v.push(0xa4);
        v.extend_from_slice(b"data");
        v.push(0x80); // empty fixmap
        v
    }

    let row1 = encode_row("0000001a"); // 26
    let row2 = encode_row("0000002b"); // 43

    let mut payload = vec![0x92u8]; // fixarray 2
    payload.extend_from_slice(&row1);
    payload.extend_from_slice(&row2);

    let bytes = collect_surrogate_bitmap(&payload).unwrap();
    let bm: SurrogateBitmap = zerompk::from_msgpack(&bytes).unwrap();
    assert!(bm.contains(Surrogate::new(26)));
    assert!(bm.contains(Surrogate::new(43)));
    assert_eq!(bm.len(), 2);
}
