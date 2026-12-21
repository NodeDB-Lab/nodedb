use super::*;
use crate::bridge::envelope::RowVersion;

fn installed_entry(
    surrogate: u32,
    identity: nodedb_types::RowIdentity,
    payload: Vec<u8>,
    version: RowVersion,
) -> WriteSetEntry {
    let value =
        nodedb_types::json_to_msgpack(&serde_json::json!({"payload": payload})).expect("body");
    let valid_interval = (version.valid_from_ms, version.valid_until_ms);
    WriteSetEntry::installed_put(
        surrogate,
        identity,
        InstalledDocument {
            canonical: value.clone(),
            stored: value.clone(),
            version,
            schema: std::sync::Arc::new(StorageMode::Schemaless),
            chain_head: None,
        },
        crate::types::document_event::DocumentPutEvent {
            new_value: value,
            old_value: None,
            valid_interval,
        },
    )
}

#[test]
fn a_capture_round_trips_every_effect() {
    let identity = nodedb_types::RowIdentity::from_user_key("r1");
    let entries = vec![
        installed_entry(1, identity.clone(), b"v".to_vec(), RowVersion::open(40)),
        installed_entry(2, identity.clone(), b"w".to_vec(), RowVersion::open(41))
            .in_collection("other".to_string()),
        WriteSetEntry::delete(3, identity.clone(), 42),
        WriteSetEntry::cancel_forward(1, identity),
        WriteSetEntry::edge(EdgeImage::Delete(EdgeDeleteRedo {
            collection: "g".into(),
            src_id: "n".into(),
            label: "L".into(),
            dst_id: "m".into(),
            edge_id: String::new(),
            src_surrogate: 3,
            dst_surrogate: 4,
            system_from: Some(9),
            applied: None,
        })),
    ];
    let mut schemas = Vec::new();
    let captured_entries = entries
        .iter()
        .map(|entry| CapturedEntry::from_entry(entry, &mut schemas).expect("capture"))
        .collect();
    let capture = WriteSetCapture {
        tenant_id: 1,
        vshard_id: 2,
        database_id: 0,
        collection: "orders".into(),
        origin: 77,
        entries: captured_entries,
        schemas,
        origin_append: OriginAppend {
            plan: vec![0x90],
            apply_key: 5,
            event_source: crate::event::EventSource::User.wal_code(),
            commit_hlc: Some(11),
            resolved_now_ms: None,
            change_position: Some((1, 2, 3)),
        },
    };
    let decoded = WriteSetCapture::from_bytes(&capture.to_bytes().unwrap()).unwrap();
    assert_eq!(decoded, capture);
    let restored = decoded.write_set().unwrap();
    assert_eq!(restored.len(), entries.len());
    for (restored, original) in restored.iter().zip(&entries) {
        assert_eq!(restored.effect, original.effect);
        assert_eq!(restored.identity, original.identity);
        assert_eq!(restored.collection, original.collection);
        assert_eq!(restored.surrogate, original.surrogate);
    }
}
#[test]
fn installed_capture_shares_schema_witnesses_and_checks_references() {
    let image = InstalledDocument {
        canonical: vec![0x80],
        stored: vec![0x80],
        version: RowVersion::open(9),
        schema: std::sync::Arc::new(StorageMode::Schemaless),
        chain_head: None,
    };
    let entries = [
        WriteSetEntry::installed_put(
            1,
            nodedb_types::RowIdentity::from_user_key("a"),
            image.clone(),
            crate::types::document_event::DocumentPutEvent {
                new_value: vec![0x81, 0xa1, b'x', 1],
                old_value: Some(vec![0x80]),
                valid_interval: (i64::MIN, i64::MAX),
            },
        ),
        WriteSetEntry::installed_put(
            2,
            nodedb_types::RowIdentity::from_user_key("b"),
            image,
            crate::types::document_event::DocumentPutEvent {
                new_value: vec![0x81, 0xa1, b'x', 1],
                old_value: Some(vec![0x80]),
                valid_interval: (i64::MIN, i64::MAX),
            },
        ),
    ];
    let mut schemas = Vec::new();
    let entries: Vec<_> = entries
        .iter()
        .map(|entry| CapturedEntry::from_entry(entry, &mut schemas).expect("capture"))
        .collect();
    assert_eq!(schemas.len(), 1);
    let shared: Vec<_> = schemas.into_iter().map(std::sync::Arc::new).collect();
    let first = entries[0].clone().into_entry(&shared).expect("first");
    let second = entries[1].clone().into_entry(&shared).expect("second");
    match (&first.effect, &second.effect) {
        (
            RowEffect::InstalledPut {
                image: first,
                event: first_event,
            },
            RowEffect::InstalledPut {
                image: second,
                event: second_event,
            },
        ) => {
            assert!(std::sync::Arc::ptr_eq(&first.schema, &second.schema));
            assert_eq!(first_event, second_event);
            assert_ne!(&first_event.new_value, &first.canonical);
            assert_eq!(
                first_event,
                &crate::types::document_event::DocumentPutEvent {
                    new_value: vec![0x81, 0xa1, b'x', 1],
                    old_value: Some(vec![0x80]),
                    valid_interval: (i64::MIN, i64::MAX),
                }
            );
        }
        _ => panic!("installed effects"),
    }
    assert!(entries[0].clone().into_entry(&[]).is_err());
}
