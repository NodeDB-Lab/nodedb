use super::*;
use nodedb_types::{DatabaseId, QualifiedCollection};

fn page(offset: usize, limit: Option<usize>) -> DocumentPageSource {
    DocumentPageSource {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "src"),
        filters: Vec::new(),
        rls_filters: Vec::new(),
        system_time: nodedb_types::SystemTimeScope::Current,
        offset,
        limit,
        column_map: Vec::new(),
    }
}

#[test]
fn a_zero_limit_reads_nothing() {
    let reader = PageReader::new(&page(0, Some(0))).expect("reader");
    assert!(reader.done);
}

#[test]
fn offset_and_limit_start_from_the_source() {
    let reader = PageReader::new(&page(3, Some(5))).expect("reader");
    assert_eq!(reader.skip, 3);
    assert_eq!(reader.remaining, Some(5));
    assert!(!reader.done);
}

#[test]
fn malformed_filters_are_an_error() {
    let mut source = page(0, None);
    source.filters = vec![0xc1];
    assert!(PageReader::new(&source).is_err());
}
