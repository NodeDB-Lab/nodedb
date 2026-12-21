use super::*;

#[test]
fn out_of_order_records_are_refused() {
    let dir = tempfile::tempdir().unwrap();
    let mut w = SortedRunWriter::create(dir.path().join("r.spill"), 0).unwrap();
    w.push(RunRecordRef {
        key: &[2],
        seq: 0,
        value: &[],
    })
    .unwrap();
    assert!(
        w.push(RunRecordRef {
            key: &[1],
            seq: 0,
            value: &[],
        })
        .is_err()
    );
    assert!(
        w.push(RunRecordRef {
            key: &[2],
            seq: 0,
            value: &[],
        })
        .is_err()
    );
}

#[test]
fn an_empty_run_leaves_no_file() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("r.spill");
    let w = SortedRunWriter::create(path.clone(), 0).unwrap();
    assert!(w.finish().unwrap().is_none());
    assert!(!path.exists());
}

#[test]
fn a_large_record_closes_its_block_by_bytes() {
    let dir = tempfile::tempdir().unwrap();
    let mut w = SortedRunWriter::create(dir.path().join("r.spill"), 0).unwrap();
    let value = vec![7u8; BLOCK_BYTES as usize];
    for key in 0..4u8 {
        w.push(RunRecordRef {
            key: &[key],
            seq: 0,
            value: &value,
        })
        .unwrap();
    }
    let run = w.finish().unwrap().unwrap();
    assert_eq!(run.pages.len(), 1);
    let reader = super::super::BlockReader::default();
    for key in 0..4u8 {
        let found = run
            .find(&[key], &reader, |_| true, |_, v| Ok(v.len()))
            .unwrap();
        assert_eq!(found, Some(value.len()));
    }
}
