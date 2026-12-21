use nodedb_types::backup_envelope::{
    EnvelopeMeta, SECTION_ORIGIN_DATABASES, Section, StoredCollectionBlob, SurrogateBindBlob,
};
use nodedb_types::{CloneOrigin, DatabaseId, Lsn};

use crate::control::security::catalog::StoredCollection;

use super::*;

fn envelope(sections: Vec<Section>) -> Envelope {
    Envelope {
        meta: EnvelopeMeta {
            tenant_id: 1,
            source_vshard_count: 1,
            hash_seed: 0,
            snapshot_watermark: 0,
        },
        sections,
    }
}

fn databases_section(names: &[(u64, &str)]) -> Section {
    let blobs: Vec<DatabaseBlob> = names
        .iter()
        .map(|(id, name)| DatabaseBlob {
            database_id: *id,
            name: (*name).to_string(),
            descriptor: Vec::new(),
            database_quota: None,
            tenant_quota: None,
        })
        .collect();
    Section {
        origin_node_id: SECTION_ORIGIN_DATABASES,
        body: zerompk::to_msgpack_vec(&blobs).unwrap(),
    }
}

fn rows_section(rows: &[StoredCollection]) -> Section {
    let blobs: Vec<StoredCollectionBlob> = rows
        .iter()
        .map(|coll| StoredCollectionBlob {
            database_id: DatabaseId::DEFAULT.as_u64(),
            name: coll.name.clone(),
            bytes: zerompk::to_msgpack_vec(coll).unwrap(),
        })
        .collect();
    Section {
        origin_node_id: SECTION_ORIGIN_CATALOG_ROWS,
        body: zerompk::to_msgpack_vec(&blobs).unwrap(),
    }
}

/// A clone row anywhere in the envelope refuses it as a whole, before any
/// earlier row is proposed: validation reads every section first.
#[test]
fn a_late_clone_row_refuses_the_whole_envelope() {
    let plain = StoredCollection::new(1, "plain", "admin");
    let mut clone = StoredCollection::new(1, "cloned", "admin");
    clone.cloned_from = Some(CloneOrigin {
        source_database: DatabaseId::new(1030),
        source_collection: "cloned".into(),
        as_of_lsn: Lsn::new(1),
        clone_created_at: Lsn::new(2),
        kv_surrogate_ceiling: None,
    });
    let env = envelope(vec![
        databases_section(&[(0, "default")]),
        rows_section(std::slice::from_ref(&plain)),
        rows_section(&[clone]),
    ]);
    let listed = BTreeSet::from([0]);
    assert!(matches!(
        validate_metadata_sections(&env, 1, &listed),
        Err(Error::BadRequest { .. })
    ));

    let env = envelope(vec![
        databases_section(&[(0, "default")]),
        rows_section(&[plain]),
    ]);
    validate_metadata_sections(&env, 1, &listed).expect("plain rows validate");
}

/// A row naming a database the envelope does not list refuses it.
#[test]
fn a_row_in_an_unlisted_database_refuses_the_envelope() {
    let env = envelope(vec![rows_section(&[StoredCollection::new(
        1, "orphan", "admin",
    )])]);
    let err = validate_metadata_sections(&env, 1, &BTreeSet::new())
        .expect_err("an unlisted database refuses");
    assert!(err.to_string().contains("does not list"), "{err}");
}

/// A catalog row belonging to a different tenant than the restore target refuses.
#[test]
fn a_catalog_row_of_another_tenant_refuses_the_envelope() {
    let env = envelope(vec![
        databases_section(&[(0, "default")]),
        rows_section(&[StoredCollection::new(2, "foreign", "admin")]),
    ]);
    let listed = BTreeSet::from([0]);
    let err = validate_metadata_sections(&env, 1, &listed)
        .expect_err("foreign-tenant catalog row must refuse");
    assert!(err.to_string().contains("not tenant 1"), "{err}");
}

/// A catalog row whose inner collection name disagrees with its blob name refuses.
#[test]
fn a_catalog_row_with_mismatched_blob_name_refuses_the_envelope() {
    let coll = StoredCollection::new(1, "actual", "admin");
    let blob = StoredCollectionBlob {
        database_id: DatabaseId::DEFAULT.as_u64(),
        name: "claimed".into(),
        bytes: zerompk::to_msgpack_vec(&coll).unwrap(),
    };
    let env = envelope(vec![
        databases_section(&[(0, "default")]),
        Section {
            origin_node_id: SECTION_ORIGIN_CATALOG_ROWS,
            body: zerompk::to_msgpack_vec(&vec![blob]).unwrap(),
        },
    ]);
    let listed = BTreeSet::from([0]);
    let err =
        validate_metadata_sections(&env, 1, &listed).expect_err("mismatched blob name must refuse");
    assert!(err.to_string().contains("names collection"), "{err}");
}

/// A surrogate bind belonging to another tenant refuses.
#[test]
fn a_surrogate_bind_of_another_tenant_refuses_the_envelope() {
    let bind = SurrogateBindBlob {
        database_id: 0,
        tenant_id: 2,
        collection: "orders".into(),
        pk: b"k1".to_vec(),
        surrogate: 1,
    };
    let env = envelope(vec![
        databases_section(&[(0, "default")]),
        Section {
            origin_node_id: SECTION_ORIGIN_SURROGATE_PK,
            body: zerompk::to_msgpack_vec(&vec![bind]).unwrap(),
        },
    ]);
    let listed = BTreeSet::from([0]);
    let err = validate_metadata_sections(&env, 1, &listed)
        .expect_err("foreign-tenant surrogate bind must refuse");
    assert!(err.to_string().contains("not tenant 1"), "{err}");
}
