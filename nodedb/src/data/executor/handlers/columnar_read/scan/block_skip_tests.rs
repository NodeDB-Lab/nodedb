use super::*;

fn bitmap(ids: &[u32]) -> SurrogateBitmap {
    let mut b = SurrogateBitmap::new();
    for id in ids {
        b.insert(Surrogate(*id));
    }
    b
}

#[test]
fn an_empty_prefilter_skips_the_block() {
    assert!(memtable_block_skipped(&bitmap(&[]), &[Some(Surrogate(1))]));
}

#[test]
fn a_disjoint_range_skips_the_block() {
    let mt = [Some(Surrogate(10)), None, Some(Surrogate(20))];
    assert!(memtable_block_skipped(&bitmap(&[1, 5]), &mt));
    assert!(memtable_block_skipped(&bitmap(&[21, 30]), &mt));
    assert!(!memtable_block_skipped(&bitmap(&[15]), &mt));
}

#[test]
fn a_memtable_without_surrogates_is_never_block_skipped() {
    assert!(!memtable_block_skipped(&bitmap(&[1]), &[None, None]));
    assert!(!memtable_block_skipped(&bitmap(&[1]), &[]));
}
