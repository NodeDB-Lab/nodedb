use super::*;

#[test]
fn bitmap_basic() {
    let mut bm = Bitmap::new(100);
    assert!(!bm.get(0));
    bm.set(0);
    bm.set(50);
    bm.set(99);
    assert!(bm.get(0));
    assert!(bm.get(50));
    assert!(bm.get(99));
    assert!(!bm.get(1));
    assert_eq!(bm.count_ones(), 3);
}

#[test]
fn bitmap_and() {
    let mut a = Bitmap::new(64);
    a.set(1);
    a.set(2);
    a.set(3);

    let mut b = Bitmap::new(64);
    b.set(2);
    b.set(3);
    b.set(4);

    let c = a.and(&b);
    assert!(!c.get(1));
    assert!(c.get(2));
    assert!(c.get(3));
    assert!(!c.get(4));
    assert_eq!(c.count_ones(), 2);
}

#[test]
fn bitmap_or() {
    let mut a = Bitmap::new(64);
    a.set(1);
    let mut b = Bitmap::new(64);
    b.set(2);
    let c = a.or(&b);
    assert!(c.get(1));
    assert!(c.get(2));
    assert_eq!(c.count_ones(), 2);
}

#[test]
fn bitmap_iter_ones() {
    let mut bm = Bitmap::new(200);
    bm.set(5);
    bm.set(100);
    bm.set(199);
    let ones: Vec<u32> = bm.iter_ones().collect();
    assert_eq!(ones, vec![5, 100, 199]);
}

#[test]
fn symbol_bitmap_index_build() {
    // 10 rows, 3 distinct symbols.
    let symbols = [0, 1, 0, 2, 1, 0, 2, 1, 0, 2];
    let idx = SymbolBitmapIndex::build(&symbols);
    assert_eq!(idx.cardinality(), 3);
    assert_eq!(idx.row_count(), 10);

    // Symbol 0 appears at positions 0, 2, 5, 8.
    let bm0 = idx.get(0).unwrap();
    assert_eq!(bm0.count_ones(), 4);
    assert!(bm0.get(0));
    assert!(bm0.get(2));
    assert!(bm0.get(5));
    assert!(bm0.get(8));

    // Symbol 1 appears at positions 1, 4, 7.
    let bm1 = idx.get(1).unwrap();
    assert_eq!(bm1.count_ones(), 3);
}

#[test]
fn symbol_bitmap_get_any() {
    let symbols = [0, 1, 2, 0, 1, 2];
    let idx = SymbolBitmapIndex::build(&symbols);

    // IN (0, 2)
    let bm = idx.get_any(&[0, 2]);
    assert_eq!(bm.count_ones(), 4); // positions 0, 2, 3, 5
    assert!(bm.get(0));
    assert!(!bm.get(1));
    assert!(bm.get(2));
    assert!(bm.get(3));
    assert!(!bm.get(4));
    assert!(bm.get(5));
}

#[test]
fn compound_filter_test() {
    let symbols = [0, 0, 1, 1, 0];
    let timestamps = [100, 200, 300, 400, 500];
    let idx = SymbolBitmapIndex::build(&symbols);

    // Filter: symbol=0 AND timestamp in [100, 300]
    let ts_bm = timestamp_range_bitmap(&timestamps, 100, 300);
    let result = idx.compound_filter(0, &ts_bm);

    // symbol=0 at positions 0,1,4. timestamp in range at 0,1,2.
    // AND: positions 0,1.
    assert_eq!(result.count_ones(), 2);
    assert!(result.get(0));
    assert!(result.get(1));
    assert!(!result.get(4)); // ts=500 out of range
}

#[test]
fn null_symbols_skipped() {
    let symbols = [0, u32::MAX, 1, u32::MAX];
    let idx = SymbolBitmapIndex::build(&symbols);
    assert_eq!(idx.cardinality(), 2); // only 0 and 1, not MAX
    assert!(idx.get(u32::MAX).is_none());
}

#[test]
fn timestamp_range_bitmap_test() {
    let ts = [100, 200, 300, 400, 500];
    let bm = timestamp_range_bitmap(&ts, 200, 400);
    assert_eq!(bm.count_ones(), 3);
    assert!(!bm.get(0));
    assert!(bm.get(1));
    assert!(bm.get(2));
    assert!(bm.get(3));
    assert!(!bm.get(4));
}
