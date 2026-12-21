use super::*;
use crate::data::executor::handlers::join::SpillPartitionWriter;

/// A resolve file of `n` parts of four bytes each.
fn file(dir: &Path, n: u8) -> PathBuf {
    let path = dir.join(RESOLVE_FILE);
    let mut writer = SpillPartitionWriter::create(&path).expect("create");
    for i in 0..n {
        writer.append_row(&[i; 4]).expect("part");
    }
    writer.finish().expect("finish")
}

#[test]
fn parts_read_in_order_and_the_last_closes_the_cursor_and_its_file() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = file(dir.path(), 3);
    let mut cursors = ResolveCursors::default();
    let txn = TxnId::new(9);
    cursors
        .open(txn, PartSource::File(path.clone()), 3, 0, None)
        .expect("open");
    assert_eq!(
        cursors.read(txn, 0, 1).expect("part 0"),
        (vec![0; 4], false)
    );
    assert!(
        cursors.read(txn, 2, 1).is_err(),
        "a skipped part is refused"
    );
    assert_eq!(
        cursors.read(txn, 1, 1).expect("part 1"),
        (vec![1; 4], false)
    );
    assert_eq!(cursors.read(txn, 2, 1).expect("part 2"), (vec![2; 4], true));
    assert!(!cursors.is_open(txn));
    assert!(!path.exists(), "the last part removes the file");
    assert!(cursors.read(txn, 3, 1).is_err());
}

#[test]
fn an_empty_resolve_answers_one_empty_last_part() {
    let mut cursors = ResolveCursors::default();
    let txn = TxnId::new(3);
    cursors
        .open(txn, PartSource::Memory(None), 0, 0, None)
        .expect("open");
    assert_eq!(cursors.read(txn, 0, 0).expect("part 0"), (Vec::new(), true));
    assert!(!cursors.is_open(txn));
}

/// A one-part resolve held in memory answers its part as the last one.
#[test]
fn a_part_in_memory_answers_as_the_last_part() {
    let mut cursors = ResolveCursors::default();
    let txn = TxnId::new(4);
    cursors
        .open(txn, PartSource::Memory(Some(vec![7; 4])), 1, 0, None)
        .expect("open");
    assert_eq!(cursors.read(txn, 0, 0).expect("part 0"), (vec![7; 4], true));
    assert!(!cursors.is_open(txn));
    assert_eq!(cursors.close(txn), None);
}

#[test]
fn only_unread_cursors_of_dead_transactions_expire() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut cursors = ResolveCursors::default();
    let (live, stale, fresh) = (TxnId::new(1), TxnId::new(2), TxnId::new(3));
    for (txn, touched) in [(live, 0), (stale, 0), (fresh, 50)] {
        let sub = dir.path().join(txn.as_u64().to_string());
        std::fs::create_dir_all(&sub).expect("dir");
        cursors
            .open(txn, PartSource::File(file(&sub, 2)), 2, touched, None)
            .expect("open");
    }
    assert_eq!(cursors.expired(10, 8, |txn| *txn == live), vec![stale]);
    assert!(
        cursors.expired(10, 0, |_| false).is_empty(),
        "the limit bounds the list"
    );
}
