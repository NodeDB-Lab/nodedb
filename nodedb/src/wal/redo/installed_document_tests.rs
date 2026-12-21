use super::*;
use crate::bridge::envelope::RowVersion;
use crate::types::hash_chain::ChainHead;

fn indexed() -> InstalledDocumentRedo<u32> {
    InstalledDocumentRedo {
        collection: "ledger".into(),
        document_id: "a".into(),
        surrogate: 7,
        event: crate::types::document_event::DocumentPutEvent {
            new_value: vec![0x81, 0xa1, b'x', 2],
            old_value: Some(vec![0x80]),
            valid_interval: (2, 8),
        },
        image: InstalledDocument {
            canonical: vec![0x81, 0xa1, b'x', 1],
            stored: vec![0x91, 1],
            version: RowVersion {
                sys_from: 37,
                valid_from_ms: 2,
                valid_until_ms: 8,
            },
            schema: 0,
            chain_head: Some(ChainHead {
                seq: 9,
                hash: "head".into(),
            }),
        },
    }
}

#[test]
fn installed_payload_preserves_exact_bytes_intervals_and_head() {
    let row = indexed();
    let decoded = InstalledDocumentRedo::<u32>::decode(&row.encode().expect("encode"))
        .expect("decode")
        .expect("installed");
    assert_eq!(decoded, row);
    let resolved = decoded.resolve(&[StorageMode::Schemaless]).expect("schema");
    let decoded =
        InstalledDocumentRedo::<StorageMode>::decode(&resolved.encode().expect("encode resolved"))
            .expect("decode resolved")
            .expect("installed");
    assert_eq!(decoded, resolved);
    assert_eq!(decoded.image.stored, vec![0x91, 1]);
    assert_ne!(decoded.image.canonical, decoded.image.stored);
    assert_ne!(decoded.event.new_value, decoded.image.canonical);
    assert_eq!(decoded.event.new_value, vec![0x81, 0xa1, b'x', 2]);
    assert_eq!(decoded.event.old_value, Some(vec![0x80]));
}

#[test]
fn installed_schema_reference_requires_a_witness() {
    assert!(indexed().resolve(&[]).is_err());
    let mut row = indexed();
    row.image.schema = 1;
    assert!(row.resolve(&[StorageMode::Schemaless]).is_err());
}

#[test]
fn installed_tagged_malformed_payloads_return_errors() {
    for payload in [
        zerompk::to_msgpack_vec(&(marker(INDEXED), ())).expect("nil"),
        zerompk::to_msgpack_vec(&vec![marker(INDEXED)]).expect("arity"),
    ] {
        assert!(InstalledDocumentRedo::<u32>::decode(&payload).is_err());
    }
    let mut trailing = indexed().encode().expect("encode");
    trailing.push(0);
    assert!(InstalledDocumentRedo::<u32>::decode(&trailing).is_err());
    assert!(
        InstalledDocumentRedo::<u32>::decode(
            &zerompk::to_msgpack_vec(&("other", ())).expect("other")
        )
        .expect("unrelated")
        .is_none()
    );
}
#[test]
fn submitted_collection_names_never_select_installed_payloads() {
    for collection in ["installed_document", "installed_document_indexed"] {
        let payload = zerompk::to_msgpack_vec(&(
            collection,
            "row",
            vec![0x80u8],
            Option::<nodedb_types::sync::wire::SyncProvenance>::None,
            7u32,
        ))
        .expect("submitted");
        assert!(
            InstalledDocumentRedo::<u32>::decode(&payload)
                .expect("unrelated indexed")
                .is_none()
        );
        assert!(
            InstalledDocumentRedo::<StorageMode>::decode(&payload)
                .expect("unrelated resolved")
                .is_none()
        );
        assert!(crate::wal::DocumentPutRedo::decode(&payload).is_some());
    }
}
