use super::*;

fn drained(spool: RevSpool<String>) -> Vec<String> {
    let mut cursor = spool.into_newest_first();
    let mut out = Vec::new();
    while let Some(entry) = cursor.next_newest().expect("read back") {
        out.push(entry);
    }
    assert_eq!(cursor.remaining(), 0);
    out
}

fn files_in(dir: &std::path::Path) -> usize {
    std::fs::read_dir(dir).map_or(0, |entries| entries.count())
}

/// The one file `spool` spilled into.
fn spool_file(spool: &RevSpool<String>) -> PathBuf {
    spool.file.as_ref().expect("spilled").path.clone()
}

#[test]
fn a_drain_returns_every_entry_newest_first_across_spills() {
    let dir = tempfile::tempdir().expect("tempdir");
    let spool_dir = dir.path().join("spool");
    let mut space = SpillSpace::new(spool_dir.clone(), "test", 0);
    let mut spool: RevSpool<String> = RevSpool::default();
    let mut want = Vec::new();
    for round in 0..399u32 {
        for index in 0..30u32 {
            let entry = format!("e{round}-{index}");
            want.push(entry.clone());
            spool.push(entry);
        }
        if round % 3 != 2 {
            spool.spill(&mut space, "undo").expect("spill");
        }
    }
    assert_eq!(files_in(&spool_dir), 1, "every spill appends to one file");
    assert_eq!(spool.len(), want.len() as u64);
    assert!(spool.tail_bytes() > 0, "the last round stays in RAM");
    want.reverse();
    assert_eq!(drained(spool), want);
    assert_eq!(files_in(&spool_dir), 0, "the drain removed the file");
}

#[test]
fn a_frame_larger_than_a_read_chunk_reads_back_whole() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut space = SpillSpace::new(dir.path().join("spool"), "test", 0);
    let mut spool: RevSpool<String> = RevSpool::default();
    let big = "x".repeat(3 * READ_CHUNK + 7);
    spool.push("small".into());
    spool.push(big.clone());
    spool.push("after".into());
    spool.spill(&mut space, "undo").expect("spill");
    assert_eq!(spool.spilled_len(), 3);
    assert_eq!(
        drained(spool),
        ["after".to_string(), big, "small".to_string()]
    );
}

#[test]
fn a_spool_that_never_spilled_drains_its_tail() {
    let mut spool: RevSpool<String> = RevSpool::default();
    spool.push("a".into());
    spool.push("b".into());
    assert_eq!(drained(spool), ["b", "a"]);
}

/// Bytes a failed spill left past the recorded length are written over
/// by the next spill, and never read: every entry drains once.
#[test]
fn bytes_past_the_recorded_length_are_written_over() {
    use std::io::Write;
    let dir = tempfile::tempdir().expect("tempdir");
    let mut space = SpillSpace::new(dir.path().join("spool"), "test", 0);
    let mut spool: RevSpool<String> = RevSpool::default();
    spool.push("a".into());
    spool.spill(&mut space, "undo").expect("spill");
    let mut junk = std::fs::OpenOptions::new()
        .append(true)
        .open(spool_file(&spool))
        .expect("open");
    junk.write_all(&[0xAB; 4096]).expect("junk");
    spool.push("b".into());
    spool.spill(&mut space, "undo").expect("spill");
    spool.push("c".into());
    assert_eq!(drained(spool), ["c", "b", "a"]);
}

/// A body whose bytes changed on disk fails its checksum.
#[test]
fn a_changed_frame_reads_back_as_corrupt() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut space = SpillSpace::new(dir.path().join("spool"), "test", 0);
    let mut spool: RevSpool<String> = RevSpool::default();
    spool.push("payload".into());
    spool.spill(&mut space, "undo").expect("spill");
    let path = spool_file(&spool);
    let mut bytes = std::fs::read(&path).expect("read");
    bytes[1] ^= 0xFF;
    std::fs::write(&path, &bytes).expect("write");
    let mut cursor = spool.into_newest_first();
    assert!(
        cursor.next_newest().is_err(),
        "the checksum catches the change"
    );
}

/// A spill that fails once its frames reached the file keeps the
/// recorded length and the tail. The next spill writes over the frames
/// it left, and every entry drains once, newest first.
#[cfg(feature = "failpoints")]
#[test]
fn a_failed_spill_loses_no_entry() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut space = SpillSpace::new(dir.path().join("spool"), "test", 0);
    let mut spool: RevSpool<String> = RevSpool::default();
    spool.push("a".into());
    spool.spill(&mut space, "undo").expect("spill");
    spool.push("b".into());
    {
        let _fail =
            nodedb_types::fail_point::FailGuard::fail("spill::spool::after_write", "disk full");
        assert!(spool.spill(&mut space, "undo").is_err());
    }
    assert_eq!(spool.spilled_len(), 1, "the file keeps its recorded frames");
    assert!(spool.tail_bytes() > 0, "the tail stays in RAM");
    spool.spill(&mut space, "undo").expect("spill");
    spool.push("c".into());
    assert_eq!(drained(spool), ["c", "b", "a"]);
}
