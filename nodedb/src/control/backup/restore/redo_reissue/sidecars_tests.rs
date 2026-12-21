use std::collections::HashMap;

use nodedb_types::Value;

use crate::engine::sparse::btree_versioned::encode_value;

use super::*;

fn name() -> RestoredName {
    RestoredName {
        bare: "vp".into(),
        stored: nodedb_types::QualifiedCollection::from_stored(
            crate::types::DatabaseId::DEFAULT,
            "vp".to_string(),
        )
        .expect("stored name"),
    }
}

/// A sidecar version keeps its tagged bytes, its system time and its
/// valid interval. A tombstone carries no body.
#[test]
fn a_sidecar_row_keeps_its_stored_bytes() {
    let mut fields = HashMap::new();
    fields.insert("id".to_string(), Value::String("v1".into()));
    let tagged = zerompk::to_msgpack_vec(&fields).expect("encode");
    let key = StorageKey::for_surrogate(Surrogate::new(5));
    let versions = vec![
        (100, encode_value(TAG_LIVE, 10, 20, &tagged)),
        (200, encode_value(TAG_TOMBSTONE, 0, 0, &[])),
    ];
    let mut sidecars = RestoredSidecars::default();
    sidecars
        .insert_row(&name(), key, &versions)
        .expect("insert");
    let rows = sidecars.take("vp");
    let row = &rows[&Surrogate::new(5)];
    assert_eq!(
        row[0],
        VectorSidecarVersion {
            sys_from: 100,
            valid_from_ms: 10,
            valid_until_ms: 20,
            body: Some(tagged),
        }
    );
    assert_eq!(row[1].sys_from, 200);
    assert!(row[1].body.is_none());
    assert!(sidecars.into_remaining().next().is_none());
}
