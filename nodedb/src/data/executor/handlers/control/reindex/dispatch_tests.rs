use super::*;

#[test]
fn no_name_selects_every_kind() {
    assert_eq!(
        IndexSelection::from_name(None),
        IndexSelection {
            hnsw: true,
            fts: true,
            csr: true,
        }
    );
}

#[test]
fn a_name_selects_its_kind_only() {
    assert_eq!(
        IndexSelection::from_name(Some("FTS")),
        IndexSelection {
            hnsw: false,
            fts: true,
            csr: false,
        }
    );
    assert_eq!(
        IndexSelection::from_name(Some("tag_idx")),
        IndexSelection {
            hnsw: false,
            fts: false,
            csr: false,
        }
    );
}
