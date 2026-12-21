use std::sync::Arc;

use nodedb_physical::physical_plan::{
    ConfigPinKey, CrsPin, DeclaredColumn, EnforcementOptions, RegisteredIndex,
    RegisteredIndexState, StorageMode, TextFieldSet,
};

use super::*;
use crate::bridge::envelope::Status;
use crate::data::executor::core_loop::tests::{make_core_with_dir, make_default_task};
use crate::data::executor::handlers::document::write::RegisterDocumentCollectionParams;

const TID: u64 = 1;
const COLLECTION: &str = "orders";

fn key() -> ConfigPinKey {
    ConfigPinKey {
        database_id: DatabaseId::DEFAULT,
        tenant_id: TenantId::new(TID),
        collection: COLLECTION.into(),
    }
}

/// A wire form that sets every field it holds.
fn wire() -> DocConfigWire {
    let mut enforcement = EnforcementOptions {
        append_only: true,
        ..EnforcementOptions::default()
    };
    enforcement
        .type_guards
        .push(nodedb_types::TypeGuardFieldDef {
            field: "sku".into(),
            type_expr: "STRING".into(),
            required: true,
            check_expr: None,
            default_expr: None,
            value_expr: None,
        });
    DocConfigWire {
        bitemporal: true,
        crdt_enabled: false,
        enforcement,
        storage_mode: StorageMode::Schemaless,
        index_paths: vec![RegisteredIndex {
            name: "by_sku".into(),
            path: "$.sku".into(),
            unique: true,
            case_insensitive: false,
            state: RegisteredIndexState::Ready,
            predicate: None,
        }],
        declared_key: Some("sku".into()),
        vector_primary: None,
        declared_columns: vec![
            DeclaredColumn::from_declared("qty", "INTEGER").expect("numeric column"),
        ],
        vector_fields: vec![("emb".into(), 3)],
    }
}

fn pin_of(wire: &DocConfigWire) -> ConfigPin {
    let (bytes, digest) = wire.pin_parts().expect("pin parts");
    ConfigPin {
        key: key(),
        digest,
        wire: bytes.into(),
    }
}

/// [`judged_config_from_pin`] with the hash of the pin's raw bytes.
fn decode(
    current: Option<&CollectionConfig>,
    pin: &ConfigPin,
) -> Result<CollectionConfig, ConfigPinError> {
    judged_config_from_pin(
        current,
        pin,
        nodedb_physical::physical_plan::pin_digest(pin.wire.as_slice()),
    )
}

fn pins(configs: Vec<ConfigPin>) -> RedoPins {
    RedoPins {
        configs: configs.into_iter().map(Arc::new).collect(),
        crs: Some(Arc::new(CrsPin {
            digest: 1,
            bytes: vec![0x90].into(),
        })),
    }
}

/// A pin decode and a `Register` of the same wire form give one config.
#[test]
fn a_pin_decodes_to_the_config_register_builds() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req_tx, _resp_rx) = make_core_with_dir(dir.path());
    let pin = pin_of(&wire());
    // The pin holds the canonical form, which Register takes as is.
    let canonical: DocConfigWire = zerompk::from_msgpack(pin.wire.as_slice()).expect("decode");
    let response = core.execute_register_document_collection(
        &make_default_task(),
        RegisterDocumentCollectionParams {
            tid: TID,
            collection: COLLECTION,
            indexes: &canonical.index_paths,
            crdt_enabled: false,
            storage_mode: &canonical.storage_mode,
            enforcement: &canonical.enforcement,
            bitemporal: canonical.bitemporal,
            conflict_policy: None,
            timeseries: None,
            vector_primary: canonical.vector_primary.as_ref(),
            vector_fields: &canonical.vector_fields,
            declared_columns: &canonical.declared_columns,
            declared_key: canonical.declared_key.as_deref(),
            text_fields: &TextFieldSet::default(),
            incarnation: nodedb_types::Hlc::ZERO,
            digest: pin.digest,
            added_columns: &[],
            pending: None,
        },
    );
    assert_eq!(response.status, Status::Ok, "{:?}", response.error_code);
    let registered = core
        .doc_configs
        .get(&(DatabaseId::DEFAULT, TenantId::new(TID), COLLECTION.into()))
        .expect("registered config")
        .clone();

    assert_eq!(decode(None, &pin).expect("decode"), registered);
    assert_eq!(decode(Some(&registered), &pin).expect("decode"), registered);
}

/// The decode keeps what the wire form does not fix and overwrites
/// what it does.
#[test]
fn a_pin_overwrites_only_the_fields_its_wire_form_fixes() {
    let mut current = CollectionConfig::new(COLLECTION).with_crdt();
    current.incarnation = nodedb_types::Hlc::new(9, 0);
    current.digest = 5;
    let pin = pin_of(&wire());
    let judged = decode(Some(&current), &pin).expect("decode");
    // The wire fixes `crdt_enabled`, so the pin's value replaces the current one.
    assert!(!judged.crdt_enabled);
    assert_eq!(judged.incarnation, nodedb_types::Hlc::new(9, 0));
    assert!(judged.bitemporal);
    assert_eq!(judged.declared_key.as_deref(), Some("sku"));
    assert_eq!(judged.declared_columns, wire().declared_columns);
    assert_eq!(judged.vector_fields, wire().vector_fields);
    assert_eq!(judged.type_guards.len(), 1);
    assert_eq!(judged.digest, pin.digest);
}

#[test]
fn a_pin_whose_digest_does_not_match_is_refused() {
    let mut pin = pin_of(&wire());
    pin.digest = pin.digest.wrapping_add(1);
    let refused = decode(None, &pin).expect_err("refused");
    assert!(matches!(refused, ConfigPinError::DigestMismatch { .. }));
    assert!(matches!(
        ErrorCode::from(refused),
        ErrorCode::RejectedPrevalidation { .. }
    ));
}

#[test]
fn a_pin_whose_bytes_do_not_decode_is_refused() {
    // The bytes hash to the digest, so the decode refuses them.
    let mut pin = pin_of(&wire());
    pin.wire = vec![0xc1].into();
    pin.digest = nodedb_physical::physical_plan::pin_digest(pin.wire.as_slice());
    assert!(matches!(
        decode(None, &pin),
        Err(ConfigPinError::Undecodable { .. })
    ));
}

#[test]
fn a_pinned_record_must_pin_every_written_collection() {
    let pinned = pins(vec![pin_of(&wire())]);
    let at = |write, collection| {
        check_written_pinned(
            &pinned,
            DatabaseId::DEFAULT,
            TenantId::new(TID),
            [(PinnedWrite::DocumentRows, COLLECTION), (write, collection)],
            &[],
        )
    };
    assert!(at(PinnedWrite::DocumentRows, COLLECTION).is_ok());
    for write in [PinnedWrite::DocumentRows, PinnedWrite::KvRows] {
        assert!(matches!(
            at(write, "ghost"),
            Err(ConfigPinError::Unpinned { collection }) if collection == "ghost"
        ));
    }
    // A write that requires no pin passes unpinned.
    assert!(at(PinnedWrite::Other, "ghost").is_ok());
    // Another tenant's collection of the same name has no pin here.
    assert!(
        check_written_pinned(
            &pinned,
            DatabaseId::DEFAULT,
            TenantId::new(2),
            [(PinnedWrite::DocumentRows, COLLECTION)],
            &[]
        )
        .is_err()
    );
    // A record with no pins skips the check.
    assert!(
        check_written_pinned(
            &RedoPins::default(),
            DatabaseId::DEFAULT,
            TenantId::new(TID),
            [(PinnedWrite::KvRows, "ghost")],
            &[],
        )
        .is_ok()
    );
}

fn sum_targets(target: &str) -> Vec<RedoSumTargets> {
    vec![RedoSumTargets {
        collection: COLLECTION.into(),
        resolved: vec![nodedb_physical::physical_plan::ResolvedSumTarget::new(
            target,
            "a1",
            nodedb_types::Surrogate::new(1),
        )],
    }]
}

/// A pinned record pins every sum target it folds into, as the
/// proposer pins them.
#[test]
fn a_pinned_record_with_an_unpinned_sum_target_is_refused() {
    let pinned = pins(vec![pin_of(&wire())]);
    let judged = |target: &str| {
        check_written_pinned(
            &pinned,
            DatabaseId::DEFAULT,
            TenantId::new(TID),
            [(PinnedWrite::DocumentRows, COLLECTION)],
            &sum_targets(target),
        )
    };
    assert!(judged(COLLECTION).is_ok());
    assert!(matches!(
        judged("accounts"),
        Err(ConfigPinError::Unpinned { collection }) if collection == "accounts"
    ));
    // A record with no pins folds into any target.
    assert!(
        check_written_pinned(
            &RedoPins::default(),
            DatabaseId::DEFAULT,
            TenantId::new(TID),
            std::iter::empty::<(PinnedWrite, &str)>(),
            &sum_targets("accounts"),
        )
        .is_ok()
    );
}
