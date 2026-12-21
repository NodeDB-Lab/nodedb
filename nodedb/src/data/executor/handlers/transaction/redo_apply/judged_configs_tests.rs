use nodedb_physical::physical_plan::{
    ConfigPinKey, DocConfigWire, EnforcementOptions, StorageMode,
};

use super::*;

const COLLECTION: &str = "orders";

fn key() -> (DatabaseId, TenantId, String) {
    (
        DatabaseId::DEFAULT,
        TenantId::new(1),
        COLLECTION.to_string(),
    )
}

fn pin() -> ConfigPin {
    pin_with(StorageMode::Schemaless)
}

fn pin_with(storage_mode: StorageMode) -> ConfigPin {
    let wire = DocConfigWire {
        bitemporal: true,
        crdt_enabled: false,
        enforcement: EnforcementOptions::default(),
        storage_mode,
        index_paths: Vec::new(),
        declared_key: None,
        vector_primary: None,
        declared_columns: Vec::new(),
        vector_fields: Vec::new(),
    };
    let (bytes, digest) = wire.pin_parts().expect("pin parts");
    ConfigPin {
        key: ConfigPinKey {
            database_id: DatabaseId::DEFAULT,
            tenant_id: TenantId::new(1),
            collection: COLLECTION.into(),
        },
        digest,
        wire: bytes.into(),
    }
}

fn view(pin: ConfigPin) -> JudgedConfigs {
    let set = Arc::new(CustomCrsSet::new());
    let bytes = zerompk::to_msgpack_vec(&*set).expect("encode set");
    let digest = pin_digest(&bytes);
    let pins = RedoPins {
        configs: vec![Arc::new(pin)],
        crs: Some(Arc::new(CrsPin {
            digest,
            bytes: bytes.into(),
        })),
    };
    JudgedConfigs::open(&pins, &set, digest)
        .expect("open")
        .expect("a pinned record opens a view")
}

fn lookup<'a>(view: &'a JudgedConfigs, configs: &'a DocConfigs) -> Option<&'a CollectionConfig> {
    view.config(configs, DatabaseId::DEFAULT, TenantId::new(1), COLLECTION)
}

/// A current config whose digest equals the pin's is the judged
/// config: nothing decodes.
#[test]
fn a_matching_digest_decodes_nothing() {
    let pin = pin();
    let mut current = CollectionConfig::new(COLLECTION).with_bitemporal(true);
    current.digest = pin.digest;
    let mut configs = DocConfigs::new();
    configs.insert(key(), current.clone());
    let view = view(pin);
    assert_eq!(lookup(&view, &configs), Some(&current));
    assert_eq!(view.decoded_configs(), 0);
    assert!(!view.crs_decoded, "the matching CRS set decodes nothing");
}

/// A 0 digest never takes the fast path, even when the pin's digest is
/// 0: the pin decodes, once.
#[test]
fn a_zero_digest_always_decodes() {
    let mut pin = pin();
    let mut configs = DocConfigs::new();
    configs.insert(key(), CollectionConfig::new(COLLECTION));
    let judged = view(pin.clone());
    let config = lookup(&judged, &configs).expect("judged config");
    assert!(config.bitemporal, "the pinned flag");
    assert_eq!(judged.decoded_configs(), 1);
    lookup(&judged, &configs).expect("judged config");
    assert_eq!(judged.decoded_configs(), 1, "the decode is kept");

    // A pin that claims digest 0 against a current digest of 0 still
    // decodes, and its digest refuses.
    pin.digest = 0;
    let mut zero = view(pin);
    assert!(!lookup(&zero, &configs).is_some_and(|config| config.bitemporal));
    assert!(matches!(
        zero.take_failure(),
        Some(ConfigPinError::DigestMismatch { .. })
    ));
}

/// A core with no config of the pinned collection decodes the pin.
#[test]
fn a_missing_current_config_decodes_the_pin() {
    let configs = DocConfigs::new();
    let judged = view(pin());
    assert!(lookup(&judged, &configs).is_some_and(|config| config.bitemporal));
    assert_eq!(judged.decoded_configs(), 1);
}

/// A decoded config reads stored rows in the core's current storage
/// mode.
#[test]
fn a_decoded_config_keeps_the_current_storage_mode() {
    let schema = nodedb_types::columnar::StrictSchema::new(vec![
        nodedb_types::columnar::ColumnDef::required(
            "id",
            nodedb_types::columnar::ColumnType::String,
        ),
    ])
    .expect("schema");
    let current =
        CollectionConfig::new(COLLECTION).with_storage_mode(StorageMode::Strict { schema });
    let mut configs = DocConfigs::new();
    configs.insert(key(), current.clone());
    let judged = view(pin());
    let config = lookup(&judged, &configs).expect("judged config");
    assert!(config.bitemporal);
    assert_eq!(config.storage_mode, current.storage_mode);
}

fn strict(columns: &[&str]) -> StorageMode {
    let columns = columns
        .iter()
        .map(|name| {
            nodedb_types::columnar::ColumnDef::nullable(
                *name,
                nodedb_types::columnar::ColumnType::String,
            )
        })
        .collect();
    StorageMode::Strict {
        schema: nodedb_types::columnar::StrictSchema::new(columns).expect("schema"),
    }
}

fn install_lookup<'a>(
    view: &'a JudgedConfigs,
    configs: &'a DocConfigs,
) -> Option<&'a CollectionConfig> {
    view.install_config(configs, DatabaseId::DEFAULT, TenantId::new(1), COLLECTION)
        .expect("install config")
}

/// The install config keeps the pin's storage mode when its kind matches
/// the core's current kind or when `current` is absent. The validate config
/// keeps the current mode always.
#[test]
fn the_install_config_takes_the_pinned_mode_of_the_current_kind() {
    let current_mode = strict(&["a", "b"]);
    let mut configs = DocConfigs::new();
    configs.insert(
        key(),
        CollectionConfig::new(COLLECTION).with_storage_mode(current_mode.clone()),
    );

    let pinned_mode = strict(&["a"]);
    let same_kind = view(pin_with(pinned_mode.clone()));
    let installed = install_lookup(&same_kind, &configs).expect("install config");
    assert_eq!(installed.storage_mode, pinned_mode);
    assert!(installed.bitemporal, "the pinned flag");
    let judged = lookup(&same_kind, &configs).expect("judged config");
    assert_eq!(judged.storage_mode, current_mode);
    assert_eq!(same_kind.installed_configs(), 1);

    let other_kind = view(pin());
    let installed = install_lookup(&other_kind, &configs).expect("install config");
    assert_eq!(installed.storage_mode, current_mode);

    let unregistered = view(pin_with(pinned_mode.clone()));
    let none = DocConfigs::new();
    let installed = install_lookup(&unregistered, &none).expect("install config");
    assert_eq!(installed.storage_mode, pinned_mode);
}

/// When `current` is absent (such as after a soft `DROP COLLECTION`), the
/// install config preserves the pin's storage mode (`Strict` or
/// `Schemaless`).
#[test]
fn an_unregistered_or_dropped_collection_keeps_its_pinned_mode() {
    let none = DocConfigs::new();
    for pinned_mode in [strict(&["id", "name"]), StorageMode::Schemaless] {
        let judged = view(pin_with(pinned_mode.clone()));
        let installed = install_lookup(&judged, &none).expect("install config");
        assert_eq!(installed.storage_mode, pinned_mode);
    }
}

/// Priming decodes every install config, and a malformed pin is kept
/// as the refusal.
#[test]
fn priming_refuses_a_malformed_pin() {
    let configs = DocConfigs::new();
    let primed = view(pin());
    primed.prime_install(&configs);
    assert_eq!(primed.installed_configs(), 1);

    let mut bad = pin();
    bad.wire = vec![0xc1].into();
    let mut refused = view(bad);
    refused.prime_install(&configs);
    assert!(matches!(
        refused.take_failure(),
        Some(ConfigPinError::DigestMismatch { .. })
    ));
}

/// A CRS pin that does not hash to its digest refuses the view.
#[test]
fn a_crs_pin_that_does_not_match_its_bytes_is_refused() {
    let set = Arc::new(CustomCrsSet::new());
    let pins = RedoPins {
        configs: Vec::new(),
        crs: Some(Arc::new(CrsPin {
            digest: 7,
            bytes: vec![0x90].into(),
        })),
    };
    assert!(matches!(
        JudgedConfigs::open(&pins, &set, 0),
        Err(ConfigPinError::CrsDigestMismatch { .. })
    ));
    assert!(
        JudgedConfigs::open(&RedoPins::default(), &set, 0)
            .expect("open")
            .is_none()
    );
}

/// A pin whose bytes do not hash to its digest is refused, even when
/// its digest equals the core's current digest. Nothing decodes, and
/// the bytes hash once.
#[test]
fn a_malformed_pin_matching_the_current_digest_is_refused() {
    let mut pin = pin();
    pin.wire = vec![0xc1].into();
    let mut current = CollectionConfig::new(COLLECTION);
    current.digest = pin.digest;
    let mut configs = DocConfigs::new();
    configs.insert(key(), current);
    let mut judged = view(pin);
    lookup(&judged, &configs).expect("current config");
    lookup(&judged, &configs).expect("current config");
    assert_eq!(judged.decoded_configs(), 0);
    assert_eq!(
        judged
            .hashed
            .iter()
            .filter(|cell| cell.get().is_some())
            .count(),
        1
    );
    let refused = judged.take_failure().expect("refused");
    assert!(matches!(refused, ConfigPinError::DigestMismatch { .. }));
    assert!(matches!(
        crate::bridge::envelope::ErrorCode::from(refused),
        crate::bridge::envelope::ErrorCode::RejectedPrevalidation { .. }
    ));
}

/// A CRS pin whose bytes do not hash to its digest is refused, even
/// when its digest equals the core's current set digest.
#[test]
fn a_malformed_crs_pin_matching_the_current_digest_is_refused() {
    let set = Arc::new(CustomCrsSet::new());
    let pins = RedoPins {
        configs: Vec::new(),
        crs: Some(Arc::new(CrsPin {
            digest: 7,
            bytes: vec![0x90].into(),
        })),
    };
    assert!(matches!(
        JudgedConfigs::open(&pins, &set, 7),
        Err(ConfigPinError::CrsDigestMismatch { .. })
    ));
}

/// The pin's canonical bytes with the outer header widened: a fixed
/// array or map header becomes its 16-bit form. The bytes decode to the
/// same wire form, whose canonical digest is the pin's.
fn non_canonical(pin: &ConfigPin) -> Vec<u8> {
    let bytes = pin.wire.as_slice();
    let (marker, count) = match bytes.first().copied() {
        Some(byte @ 0x90..=0x9f) => (0xdc, byte & 0x0f),
        Some(byte @ 0x80..=0x8f) => (0xde, byte & 0x0f),
        other => panic!("the wire form opens with a fixed array or map: {other:?}"),
    };
    let mut widened = vec![marker, 0, count];
    widened.extend_from_slice(&bytes[1..]);
    widened
}

/// Bytes that are not canonical refuse on the decode path and on the
/// fast path alike, though they decode to a config with the pin's
/// canonical digest.
#[test]
fn non_canonical_bytes_refuse_on_every_path() {
    let canonical = pin();
    let widened = non_canonical(&canonical);
    let decoded: DocConfigWire = zerompk::from_msgpack(&widened).expect("decode");
    assert_eq!(decoded.digest().expect("digest"), canonical.digest);
    let mut pin = canonical;
    pin.wire = widened.into();

    // The decode path: the core holds no config of the collection.
    let configs = DocConfigs::new();
    let mut judged = view(pin.clone());
    lookup(&judged, &configs);
    assert_eq!(judged.decoded_configs(), 0, "nothing decodes");
    assert!(matches!(
        judged.take_failure(),
        Some(ConfigPinError::DigestMismatch { .. })
    ));

    // The fast path: the core's current digest is the pin's.
    let mut current = CollectionConfig::new(COLLECTION);
    current.digest = pin.digest;
    let mut configs = DocConfigs::new();
    configs.insert(key(), current);
    let mut judged = view(pin);
    lookup(&judged, &configs);
    assert!(matches!(
        judged.take_failure(),
        Some(ConfigPinError::DigestMismatch { .. })
    ));
}
