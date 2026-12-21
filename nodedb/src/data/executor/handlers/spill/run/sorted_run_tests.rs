use super::super::record::RunRecordRef;
use super::super::stream::RunStream;
use super::super::writer::SortedRunWriter;
use super::*;

type Owned = Vec<(Vec<u8>, u64, Vec<u8>)>;

fn write(dir: &Path, records: &Owned) -> SortedRun {
    let mut w = SortedRunWriter::create(dir.join("r.spill"), 0).unwrap();
    for (key, seq, value) in records {
        w.push(RunRecordRef {
            key,
            seq: *seq,
            value,
        })
        .unwrap();
    }
    w.finish().unwrap().unwrap()
}

fn sorted(mut records: Owned) -> Owned {
    records.sort_by(|a, b| a.0.cmp(&b.0).then(b.1.cmp(&a.1)));
    records
}

#[test]
fn find_returns_newest_version_across_blocks() {
    let dir = tempfile::tempdir().unwrap();
    let mut owned: Owned = (0..200u32)
        .map(|i| (i.to_be_bytes().to_vec(), 1, vec![i as u8]))
        .collect();
    // Many versions of one key cross block boundaries.
    let hot = 100u32.to_be_bytes().to_vec();
    owned.retain(|(k, _, _)| k != &hot);
    for seq in (0..80u64).rev() {
        owned.push((hot.clone(), seq + 10, vec![seq as u8]));
    }
    let run = write(dir.path(), &sorted(owned));
    let reader = BlockReader::default();

    let seq_of = |seq: u64, _: &[u8]| Ok::<u64, crate::Error>(seq);
    assert_eq!(run.find(&hot, &reader, |_| true, seq_of).unwrap(), Some(89));
    let older = run.find(&hot, &reader, |seq| seq < 50, seq_of).unwrap();
    assert_eq!(older, Some(49));
    let value = run
        .find(
            &7u32.to_be_bytes(),
            &reader,
            |_| true,
            |_, v| Ok(v.to_vec()),
        )
        .unwrap();
    assert_eq!(value, Some(vec![7]));
    // A key past the last record costs no read.
    let before = reader.reads();
    let past = run
        .find(&1_000u32.to_be_bytes(), &reader, |_| true, seq_of)
        .unwrap();
    assert!(past.is_none());
    assert_eq!(reader.reads(), before);
}

/// Keys long enough that the index spans several pages.
fn paged_records() -> Owned {
    (0..2_000u32)
        .map(|i| {
            let mut key = vec![0u8; 600];
            key[..4].copy_from_slice(&i.to_be_bytes());
            (key, u64::from(i), i.to_le_bytes().to_vec())
        })
        .collect()
}

#[test]
fn find_and_scan_cross_index_pages() {
    let dir = tempfile::tempdir().unwrap();
    let records = paged_records();
    let run = write(dir.path(), &records);
    assert!(run.pages.len() > 1, "pages {}", run.pages.len());
    let reader = BlockReader::default();
    for (key, seq, value) in records.iter().step_by(97) {
        let found = run
            .find(key, &reader, |_| true, |s, v| Ok((s, v.to_vec())))
            .unwrap();
        assert_eq!(found, Some((*seq, value.clone())));
        // A scan from the key reaches it before any later key.
        let mut stream = RunStream::from_key(&run, key, &reader).unwrap();
        let first_at_or_after = std::iter::from_fn(|| stream.next_record().unwrap())
            .find(|record| record.key.as_slice() >= key.as_slice())
            .unwrap();
        assert_eq!(&first_at_or_after.key, key);
    }
    // Between two keys: absent, and a scan starts at the next key.
    let mut between = records[500].0.clone();
    between.push(0);
    assert!(
        run.find(&between, &reader, |_| true, |s, _| Ok(s))
            .unwrap()
            .is_none()
    );
    let mut stream = RunStream::from_key(&run, &between, &reader).unwrap();
    let next = std::iter::from_fn(|| stream.next_record().unwrap())
        .find(|record| record.key.as_slice() >= between.as_slice())
        .unwrap();
    assert_eq!(next.key, records[501].0);
    // Past the last key, a scan starts at the file end.
    let mut last = records.last().unwrap().0.clone();
    last.push(0);
    assert_eq!(run.scan_offset(&last, &reader).unwrap(), run.end);
}

#[test]
fn resident_bytes_count_page_summaries_not_records() {
    let dir = tempfile::tempdir().unwrap();
    let run = write(dir.path(), &paged_records());
    let summaries: usize = run.pages.iter().map(|p| p.first_key.len()).sum();
    assert!(run.resident_bytes() >= summaries + run.last_key.len());
    // Far below the run's 1.2 MB of keys.
    assert!(run.resident_bytes() < 64 * 1024);
}
