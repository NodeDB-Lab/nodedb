use super::*;

#[test]
fn reads_a_range_through_one_handle_and_refuses_one_past_the_end() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("b");
    std::fs::write(&path, (0..=255u8).collect::<Vec<_>>()).unwrap();
    let file = RunFile::new(path.clone());
    let reader = BlockReader::default();
    let read = |offset, len| reader.read_with(&file, offset, len, |b| Ok(b.to_vec()));
    assert_eq!(read(10, 3).unwrap(), vec![10, 11, 12]);
    assert_eq!(read(0, 2).unwrap(), vec![0, 1]);
    assert!(read(250, 10).is_err());
    assert_eq!(reader.reads(), 3);

    // The open handle still reads after the path is unlinked; removing
    // the file closes the handle first.
    std::fs::remove_file(&path).unwrap();
    assert_eq!(read(5, 1).unwrap(), vec![5]);
    file.remove().unwrap();
}

#[test]
fn an_encoded_key_matches_its_owned_form() {
    let reader = BlockReader::default();
    let borrowed = reader
        .with_encoded_key(&("a", "b", "c"), |b| Ok(b.to_vec()))
        .unwrap();
    let owned =
        zerompk::to_msgpack_vec(&("a".to_string(), "b".to_string(), "c".to_string())).unwrap();
    assert_eq!(borrowed, owned);
    let coord: &[u8] = &[1, 2, 3];
    let borrowed = reader.with_encoded_key(&coord, |b| Ok(b.to_vec())).unwrap();
    assert_eq!(borrowed, zerompk::to_msgpack_vec(&vec![1u8, 2, 3]).unwrap());
}
