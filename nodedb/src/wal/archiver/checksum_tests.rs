use super::*;

#[test]
fn chunked_checksum_equals_the_one_shot_checksum() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("seg");
    let bytes: Vec<u8> = (0..(CHECKSUM_CHUNK_BYTES * 2 + 17))
        .map(|i| (i % 251) as u8)
        .collect();
    std::fs::write(&path, &bytes).unwrap();
    assert_eq!(segment_crc32c(&path).unwrap(), crc32c::crc32c(&bytes));
}
