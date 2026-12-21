use super::*;

fn drained(spool: Spool<String>) -> Vec<String> {
    let mut out = Vec::new();
    spool
        .drain(|entry| {
            out.push(entry);
            Ok(())
        })
        .expect("drain");
    out
}

/// Open file descriptors of this process.
fn open_handles() -> usize {
    std::fs::read_dir("/proc/self/fd").map_or(0, |entries| entries.count())
}

fn files_in(dir: &std::path::Path) -> usize {
    std::fs::read_dir(dir).map_or(0, |entries| entries.count())
}

#[test]
fn a_drain_returns_every_entry_in_write_order_across_spills() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut space = SpillSpace::new(dir.path().join("spool"), "test", 0);
    let mut spool: Spool<String> = Spool::default();
    let mut want = Vec::new();
    for round in 0..5u32 {
        for index in 0..300u32 {
            let entry = format!("e{round}-{index}");
            want.push(entry.clone());
            spool.push(entry);
        }
        if round % 2 == 0 {
            spool.spill(&mut space, "spool").expect("spill");
            assert_eq!(spool.tail_bytes(), 0);
        }
    }
    // Rounds 0, 2 and 4 spill everything pushed so far: 1500 entries,
    // each once, and an empty tail.
    assert_eq!(spool.spilled_len(), 1500);
    assert_eq!(spool.tail_bytes(), 0);
    assert_eq!(drained(spool), want);
}

#[test]
fn many_spills_keep_one_file_and_one_handle() {
    let dir = tempfile::tempdir().expect("tempdir");
    let spool_dir = dir.path().join("spool");
    let mut space = SpillSpace::new(spool_dir.clone(), "test", 0);
    let mut spool: Spool<String> = Spool::default();
    let baseline = open_handles();
    let mut written = 0u64;
    for spill in 0..2_000u64 {
        for index in 0..3u64 {
            spool.push(format!("s{spill}-{index}"));
            written += 1;
        }
        spool.spill(&mut space, "spool").expect("spill");
        assert!(
            open_handles() <= baseline,
            "no handle stays open after a spill"
        );
    }
    assert_eq!(files_in(&spool_dir), 1, "every spill appends to one file");
    assert_eq!(spool.spilled_len(), written);

    let mut peak = 0;
    let mut count = 0u64;
    spool
        .drain(|_| {
            peak = peak.max(open_handles().saturating_sub(baseline));
            count += 1;
            Ok(())
        })
        .expect("drain");
    assert_eq!(count, written);
    assert!(peak <= 2, "a drain holds {peak} handles past the baseline");
    assert!(open_handles() <= baseline, "the drain closed its handle");
    assert_eq!(files_in(&spool_dir), 0, "the drain removed the file");
}

#[test]
fn a_spool_that_never_spilled_drains_its_tail() {
    let mut spool: Spool<String> = Spool::default();
    spool.push("a".into());
    spool.push("b".into());
    assert!(spool.tail_bytes() > 0);
    assert_eq!(drained(spool), ["a", "b"]);
}

/// The one file `spool` spilled into.
fn spool_file(spool: &Spool<String>) -> PathBuf {
    spool.file.as_ref().expect("spilled").path.clone()
}

/// Bytes a failed spill left past the recorded length are written over
/// by the next spill, and never read: every entry drains once.
#[test]
fn bytes_past_the_recorded_length_are_written_over() {
    use std::io::Write;
    let dir = tempfile::tempdir().expect("tempdir");
    let mut space = SpillSpace::new(dir.path().join("spool"), "test", 0);
    let mut spool: Spool<String> = Spool::default();
    spool.push("a".into());
    spool.spill(&mut space, "spool").expect("spill");
    let mut junk = std::fs::OpenOptions::new()
        .append(true)
        .open(spool_file(&spool))
        .expect("open");
    junk.write_all(&[0xAB; 4096]).expect("junk");
    spool.push("b".into());
    spool.spill(&mut space, "spool").expect("spill");
    spool.push("c".into());
    assert_eq!(drained(spool), ["a", "b", "c"]);
}

/// A body whose bytes changed on disk fails its checksum.
#[test]
fn a_changed_frame_reads_back_as_corrupt() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut space = SpillSpace::new(dir.path().join("spool"), "test", 0);
    let mut spool: Spool<String> = Spool::default();
    spool.push("payload".into());
    spool.spill(&mut space, "spool").expect("spill");
    let path = spool_file(&spool);
    let mut bytes = std::fs::read(&path).expect("read");
    let last = bytes.len() - 1;
    bytes[last] ^= 0xFF;
    std::fs::write(&path, &bytes).expect("write");
    assert!(
        spool.drain(|_| Ok(())).is_err(),
        "the checksum catches the change"
    );
}

/// A spill that fails once its frames reached the file keeps the
/// recorded length and the tail, and loses no entry.
#[cfg(feature = "failpoints")]
#[test]
fn a_failed_spill_loses_no_entry() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut space = SpillSpace::new(dir.path().join("spool"), "test", 0);
    let mut spool: Spool<String> = Spool::default();
    spool.push("a".into());
    spool.spill(&mut space, "spool").expect("spill");
    spool.push("b".into());
    {
        let _fail =
            nodedb_types::fail_point::FailGuard::fail("spill::spool::after_write", "disk full");
        assert!(spool.spill(&mut space, "spool").is_err());
    }
    assert_eq!(spool.spilled_len(), 1, "the file keeps its recorded frames");
    spool.spill(&mut space, "spool").expect("spill");
    spool.push("c".into());
    assert_eq!(drained(spool), ["a", "b", "c"]);
}
