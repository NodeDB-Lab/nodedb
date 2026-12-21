use super::*;
use nodedb_sql::types_array::{ArrayAttrLiteral, ArrayCoordLiteral};

fn row(n: i64) -> ArrayInsertRow {
    ArrayInsertRow {
        coords: vec![ArrayCoordLiteral::Int64(n)],
        attrs: vec![ArrayAttrLiteral::Int64(n)],
    }
}

#[test]
fn one_bucket_chunks_by_size_in_order() {
    let mut chunker = ArrayChunker::new(100);
    let mut chunks = Vec::new();
    for n in 1..=10 {
        chunks.extend(chunker.push(0, n as usize, row(n), 30));
    }
    chunks.extend(chunker.finish());
    let sizes: Vec<usize> = chunks.iter().map(|c| c.rows.len()).collect();
    assert_eq!(sizes, vec![4, 4, 2]);
    let firsts: Vec<usize> = chunks.iter().map(|c| c.first_row).collect();
    assert_eq!(firsts, vec![1, 5, 9]);
}

#[test]
fn the_pending_cap_flushes_the_fullest_bucket() {
    let mut chunker = ArrayChunker::new(100);
    // Buckets of 95, 90, 90 and 90 bytes: 365 pending, under the 400 cap.
    assert!(chunker.push(1, 1, row(1), 95).is_none());
    for v in 2..=4u32 {
        assert!(chunker.push(v, v as usize, row(i64::from(v)), 90).is_none());
    }
    // 40 bytes on a fifth bucket reach 405. No bucket is full, so the
    // fullest, bucket 1, dispatches.
    let chunk = chunker.push(5, 5, row(5), 40).expect("flush");
    assert_eq!(chunk.first_row, 1);
    assert_eq!(chunk.rows.len(), 1);
    let left: Vec<usize> = chunker.finish().iter().map(|c| c.first_row).collect();
    assert_eq!(left, vec![2, 3, 4, 5]);
}

#[test]
fn many_small_buckets_flush_before_the_cap_is_passed() {
    let mut chunker = ArrayChunker::new(100);
    let mut flushed = 0;
    for v in 0..20u32 {
        if chunker
            .push(v, v as usize + 1, row(i64::from(v)), 25)
            .is_some()
        {
            flushed += 1;
        }
    }
    assert!(flushed > 0, "pending rows across buckets stay bounded");
}
