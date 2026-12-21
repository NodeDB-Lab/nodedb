// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::csr::index::Direction;
use crate::test_support::test_memory;

#[test]
fn checkpoint_roundtrip_unweighted() {
    let mut csr = CsrIndex::new(test_memory());
    csr.add_edge("a", "KNOWS", "b").unwrap();
    csr.add_edge("b", "KNOWS", "c").unwrap();
    csr.compact()
        .expect("test governor ceiling covers this reservation");

    let bytes = csr
        .checkpoint_to_bytes()
        .expect("test governor ceiling covers this reservation");
    let restored = CsrIndex::from_checkpoint(&bytes, test_memory())
        .expect("roundtrip")
        .unwrap();
    assert_eq!(restored.node_count(), 3);
    assert_eq!(restored.edge_count(), 2);
    assert!(!restored.has_weights());

    let n = restored.neighbors("a", &["KNOWS"], Direction::Out);
    assert_eq!(n.len(), 1);
    assert_eq!(n[0].1, "b");
}

#[test]
fn checkpoint_roundtrip_weighted() {
    let mut csr = CsrIndex::new(test_memory());
    csr.add_edge_weighted("a", "R", "b", 2.5).unwrap();
    csr.add_edge_weighted("b", "R", "c", 7.0).unwrap();
    csr.add_edge("c", "R", "d").unwrap();
    csr.compact()
        .expect("test governor ceiling covers this reservation");

    let bytes = csr
        .checkpoint_to_bytes()
        .expect("test governor ceiling covers this reservation");
    let restored = CsrIndex::from_checkpoint(&bytes, test_memory())
        .expect("roundtrip")
        .unwrap();
    assert!(restored.has_weights());
    assert_eq!(restored.edge_weight("a", "R", "b"), Some(2.5));
    assert_eq!(restored.edge_weight("b", "R", "c"), Some(7.0));
    assert_eq!(restored.edge_weight("c", "R", "d"), Some(1.0));
}

#[test]
fn checkpoint_roundtrip_with_buffer() {
    let mut csr = CsrIndex::new(test_memory());
    csr.add_edge("a", "L", "b").unwrap();
    // Don't compact — edges in buffer.
    let bytes = csr
        .checkpoint_to_bytes()
        .expect("test governor ceiling covers this reservation");
    let restored = CsrIndex::from_checkpoint(&bytes, test_memory())
        .expect("roundtrip")
        .unwrap();
    assert_eq!(restored.edge_count(), 1);
}

#[test]
fn golden_header_layout() {
    let mut csr = CsrIndex::new(test_memory());
    csr.add_edge("a", "KNOWS", "b").unwrap();
    let bytes = csr
        .checkpoint_to_bytes()
        .expect("test governor ceiling covers this reservation");
    // Magic at bytes[0..6].
    assert_eq!(&bytes[0..6], b"RKCS1\0");
    // Version byte at bytes[6].
    assert_eq!(bytes[6], super::CSR_FORMAT_VERSION);
    // rkyv payload follows immediately.
    assert!(bytes.len() > 7);
}

#[test]
fn version_mismatch_returns_error() {
    let mut csr = CsrIndex::new(test_memory());
    csr.add_edge("a", "KNOWS", "b").unwrap();
    let mut bytes = csr
        .checkpoint_to_bytes()
        .expect("test governor ceiling covers this reservation");
    // Corrupt the version byte to an unsupported value.
    bytes[6] = 0;
    match CsrIndex::from_checkpoint(&bytes, test_memory()) {
        Err(CsrCheckpointError::UnsupportedVersion { found, expected }) => {
            assert_eq!(found, 0);
            assert_eq!(expected, super::CSR_FORMAT_VERSION);
        }
        Err(other) => panic!("unexpected error: {other}"),
        Ok(_) => panic!("expected UnsupportedVersion error, got Ok"),
    }
}

#[test]
fn checkpoint_v2_roundtrips_per_collection_surrogates() {
    use nodedb_types::Surrogate;

    let mut csr = CsrIndex::new(test_memory());
    csr.add_edge_in_collection("a", "LINK", "c", "x1").unwrap();
    csr.add_edge_in_collection("a", "LINK", "c", "x2").unwrap();
    csr.set_node_surrogate("x1", "a", Surrogate::new(10));
    csr.set_node_surrogate("x1", "c", Surrogate::new(20));
    csr.set_node_surrogate("x2", "a", Surrogate::new(110));
    csr.set_node_surrogate("x2", "c", Surrogate::new(120));
    csr.compact()
        .expect("test governor ceiling covers this reservation");

    let bytes = csr
        .checkpoint_to_bytes()
        .expect("test governor ceiling covers this reservation");
    assert_eq!(bytes[6], CSR_FORMAT_VERSION);

    let restored = CsrIndex::from_checkpoint(&bytes, test_memory())
        .expect("roundtrip")
        .unwrap();
    assert_eq!(restored.node_surrogate("x1", "a"), Some(Surrogate::new(10)));
    assert_eq!(restored.node_surrogate("x1", "c"), Some(Surrogate::new(20)));
    assert_eq!(
        restored.node_surrogate("x2", "a"),
        Some(Surrogate::new(110))
    );
    assert_eq!(
        restored.node_surrogate("x2", "c"),
        Some(Surrogate::new(120))
    );
    assert_eq!(
        restored.node_id_for_surrogate("x1", Surrogate::new(10)),
        Some("a")
    );
    assert_eq!(
        restored.node_id_for_surrogate("x2", Surrogate::new(10)),
        None
    );
    assert_eq!(
        restored.node_id_for_surrogate("x2", Surrogate::new(110)),
        Some("a")
    );
    assert_eq!(
        restored.node_id_for_surrogate("x1", Surrogate::new(110)),
        None
    );
}

#[test]
fn corrupt_rkyv_payload_returns_deserialize_error() {
    let mut bytes = RKYV_MAGIC.to_vec();
    bytes.push(CSR_FORMAT_VERSION);
    bytes.extend_from_slice(&[0xff; 32]);
    assert!(matches!(
        CsrIndex::from_checkpoint(&bytes, test_memory()),
        Err(CsrCheckpointError::RkyvDeserialize)
    ));
    assert!(matches!(
        CsrIndex::from_checkpoint(b"NOHDR1234", test_memory()),
        Ok(None)
    ));
}
