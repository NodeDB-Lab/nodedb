// SPDX-License-Identifier: BUSL-1.1

use super::*;
use crate::data::executor::handlers::spill::run::index_page::PAGE_BYTES;

/// Index entry bytes beside the key.
const ENTRY_FIXED: usize = 20;

fn rev(journal: &SpilledJournal<u64>, bound: u64, reader: &BlockReader) -> Vec<(u64, u64)> {
    let mut out = Vec::new();
    journal
        .for_each_rev(bound, reader, |seq, entry| {
            out.push((seq, entry));
            Ok(())
        })
        .unwrap();
    out
}

fn fwd(journal: &SpilledJournal<u64>, bound: u64, reader: &BlockReader) -> Vec<(u64, u64)> {
    let mut out = Vec::new();
    journal
        .for_each_from(bound, reader, |seq, entry| {
            out.push((seq, entry));
            Ok(())
        })
        .unwrap();
    out
}

fn check(journal: &SpilledJournal<u64>, model: &[(u64, u64)], bound: u64, reader: &BlockReader) {
    let want: Vec<(u64, u64)> = model.iter().copied().filter(|(s, _)| *s >= bound).collect();
    assert_eq!(fwd(journal, bound, reader), want, "forward from {bound}");
    let want_rev: Vec<(u64, u64)> = want.into_iter().rev().collect();
    assert_eq!(
        rev(journal, bound, reader),
        want_rev,
        "reverse from {bound}"
    );
}

fn spill(journal: &mut SpilledJournal<u64>, path: PathBuf, entries: &[(u64, u64)]) {
    journal
        .spill(path, entries.iter().map(|(s, e)| (*s, e)), None)
        .unwrap();
}

#[test]
fn reverse_and_forward_reads_honour_the_bound_and_truncate() {
    let dir = tempfile::tempdir().unwrap();
    let reader = BlockReader::default();
    let mut journal: SpilledJournal<String> = SpilledJournal::default();
    let first: Vec<(u64, String)> = (0..600u64).map(|s| (s * 2, format!("e{s}"))).collect();
    journal
        .spill(
            dir.path().join("j0"),
            first.iter().map(|(s, e)| (*s, e)),
            None,
        )
        .unwrap();
    let second: Vec<(u64, String)> = (600..700u64).map(|s| (s * 2, format!("e{s}"))).collect();
    journal
        .spill(
            dir.path().join("j1"),
            second.iter().map(|(s, e)| (*s, e)),
            None,
        )
        .unwrap();

    let mut rev = Vec::new();
    journal
        .for_each_rev(1_000, &reader, |seq, _| {
            rev.push(seq);
            Ok(())
        })
        .unwrap();
    assert_eq!(rev.first(), Some(&1_398));
    assert_eq!(rev.last(), Some(&1_000));
    assert!(rev.windows(2).all(|w| w[0] > w[1]));
    assert_eq!(rev.len(), 200);

    let mut fwd = Vec::new();
    journal
        .for_each_from(999, &reader, |seq, _| {
            fwd.push(seq);
            Ok(())
        })
        .unwrap();
    assert_eq!(fwd.first(), Some(&1_000));
    assert_eq!(fwd.len(), 200);

    journal.truncate(1_001, None).unwrap();
    assert!(!dir.path().join("j1").exists());
    let mut left = Vec::new();
    journal
        .for_each_rev(0, &reader, |seq, _| {
            left.push(seq);
            Ok(())
        })
        .unwrap();
    assert_eq!(left.first(), Some(&1_000));
    assert_eq!(left.len(), 501);
}

#[test]
fn forward_and_reverse_replay_match_a_model_across_many_pages() {
    let dir = tempfile::tempdir().unwrap();
    let reader = BlockReader::default();
    let mut journal: SpilledJournal<u64> = SpilledJournal::default();
    let first: Vec<(u64, u64)> = (0..400_000u64).map(|s| (s * 2, s ^ 0x5555)).collect();
    let second: Vec<(u64, u64)> = (400_000..420_000u64).map(|s| (s * 2, s ^ 0x5555)).collect();
    spill(&mut journal, dir.path().join("j0"), &first);
    spill(&mut journal, dir.path().join("j1"), &second);
    let pages = &journal.files[0].pages;
    assert!(pages.len() >= 3, "pages {}", pages.len());
    let page_seq = pages[1].first_seq;
    let block_seq = pages[2].first_seq + 2 * 256 * 7;
    let mut model: Vec<(u64, u64)> = first.iter().chain(&second).copied().collect();

    for bound in [
        page_seq - 1,
        page_seq,
        page_seq + 1,
        block_seq - 1,
        block_seq,
        799_999,
        800_000,
        839_998,
        839_999,
    ] {
        check(&journal, &model, bound, &reader);
    }

    let cut = block_seq + 10;
    journal.truncate(cut, None).unwrap();
    assert!(!dir.path().join("j1").exists());
    model.retain(|(s, _)| *s < cut);
    let more: Vec<(u64, u64)> = (cut..cut + 1_000).map(|s| (s, s + 1)).collect();
    spill(&mut journal, dir.path().join("j2"), &more);
    model.extend_from_slice(&more);
    for bound in [0, page_seq, block_seq, cut - 1, cut, cut + 500, cut + 1_000] {
        check(&journal, &model, bound, &reader);
    }
    journal.truncate(0, None).unwrap();
    assert!(journal.files.is_empty());
    assert_eq!(journal.heap_bytes(), 0);
}

#[test]
fn resident_bytes_stay_within_one_summary_per_index_page() {
    let dir = tempfile::tempdir().unwrap();
    let mut journal: SpilledJournal<u64> = SpilledJournal::default();
    assert_eq!(journal.heap_bytes(), 0);
    let entries: Vec<(u64, u64)> = (0..300_000u64).map(|s| (s, s)).collect();
    spill(&mut journal, dir.path().join("j0"), &entries);

    let blocks = entries.len().div_ceil(JOURNAL_BLOCK_ENTRIES);
    let entries_per_page = (PAGE_BYTES - 1) / (ENTRY_FIXED + SEQ_KEY);
    let pages_bound = blocks.div_ceil(entries_per_page);
    let file = &journal.files[0];
    assert!(
        file.pages.len() <= pages_bound,
        "pages {} > {pages_bound}",
        file.pages.len()
    );
    let bound = std::mem::size_of::<JournalFile>()
        + file.file.path().as_os_str().len()
        + pages_bound * std::mem::size_of::<JournalPage>();
    assert!(journal.heap_bytes() > 0);
    assert!(
        journal.heap_bytes() <= bound,
        "{} > {bound}",
        journal.heap_bytes()
    );
    assert!(journal.heap_bytes() < blocks * std::mem::size_of::<JournalBlock>() / 10);
}
