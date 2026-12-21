// SPDX-License-Identifier: BUSL-1.1

//! The config pins of a committed redo, as a core receives them.
//!
//! - [`judged_config_from_pin`] decodes one pin, with no catalog, into the
//!   config a validate judges under.
//! - [`check_written_pinned`] refuses a pinned record that writes a
//!   document or KV collection it carries no pin of.
//!
//! Every replica holds the same pin bytes, so each refusal here is final.

use nodedb_physical::physical_plan::{
    ConfigPin, CrsPin, DocConfigWire, PinnedWrite, RedoPins, RedoSumTargets,
};
use nodedb_types::{CollectionKey, DatabaseId, QualifiedCollection, TenantId};

use crate::bridge::envelope::ErrorCode;
use crate::data::executor::handlers::document::write::WireConfigFields;
use crate::engine::document::store::CollectionConfig;

/// A config pin a core cannot judge under.
#[derive(Debug, thiserror::Error)]
pub(in crate::data::executor) enum ConfigPinError {
    #[error("the config pin of {collection} does not decode: {detail}")]
    Undecodable { collection: String, detail: String },
    #[error(
        "the config pin of {collection} carries digest {pinned}, but its wire bytes hash to \
         {derived}"
    )]
    DigestMismatch {
        collection: String,
        pinned: u64,
        derived: u64,
    },
    #[error("the pinned write writes {collection} but carries no config pin of it")]
    Unpinned { collection: String },
    #[error("the pinned replicated write carries no CRS pin")]
    CrsUnpinned,
    #[error("the CRS pin does not decode: {detail}")]
    CrsUndecodable { detail: String },
    #[error("the CRS pin carries digest {pinned}, but its bytes hash to {derived}")]
    CrsDigestMismatch { pinned: u64, derived: u64 },
}

impl From<ConfigPinError> for ErrorCode {
    fn from(e: ConfigPinError) -> Self {
        Self::RejectedPrevalidation {
            reason: e.to_string(),
        }
    }
}

impl From<ConfigPinError> for crate::Error {
    fn from(e: ConfigPinError) -> Self {
        Self::RejectedPrevalidation {
            constraint: "config_pin".into(),
            reason: e.to_string(),
        }
    }
}

/// Refuse `pin` unless `derived`, the hash of its raw wire bytes, is its
/// digest. Every path checks a config pin by this one rule, before any
/// decode. The proposer pins canonical bytes, so a pin that passes holds
/// them.
pub(in crate::data::executor) fn check_config_pin_hash(
    pin: &ConfigPin,
    derived: u64,
) -> Result<(), ConfigPinError> {
    if derived == pin.digest {
        return Ok(());
    }
    Err(ConfigPinError::DigestMismatch {
        collection: pin.key.collection.clone(),
        pinned: pin.digest,
        derived,
    })
}

/// Refuse a CRS `pin` unless `derived`, the hash of its raw bytes, is its
/// digest: the CRS form of [`check_config_pin_hash`].
pub(in crate::data::executor) fn check_crs_pin_hash(
    pin: &CrsPin,
    derived: u64,
) -> Result<(), ConfigPinError> {
    if derived == pin.digest {
        return Ok(());
    }
    Err(ConfigPinError::CrsDigestMismatch {
        pinned: pin.digest,
        derived,
    })
}

/// The config `pin` fixes. `derived` is the hash of its raw wire bytes,
/// checked by [`check_config_pin_hash`] before the decode. The config
/// starts from `current`, the core's entry for the pin's key, or a fresh
/// config when the core holds none. The wire form's fields and the pin's
/// digest overwrite it.
pub(in crate::data::executor) fn judged_config_from_pin(
    current: Option<&CollectionConfig>,
    pin: &ConfigPin,
    derived: u64,
) -> Result<CollectionConfig, ConfigPinError> {
    check_config_pin_hash(pin, derived)?;
    let collection = pin.key.collection.as_str();
    let undecodable = |detail: String| ConfigPinError::Undecodable {
        collection: collection.to_string(),
        detail,
    };
    let wire: DocConfigWire =
        zerompk::from_msgpack(pin.wire.as_slice()).map_err(|e| undecodable(e.to_string()))?;
    // A type guard violation names the collection the user wrote.
    let key = CollectionKey::from_qualified_str(pin.key.database_id, collection)
        .map_err(|e| undecodable(e.to_string()))?;
    let mut config = current
        .cloned()
        .unwrap_or_else(|| CollectionConfig::new(collection));
    WireConfigFields::from_wire(wire, key.name()).overwrite(&mut config);
    config.digest = pin.digest;
    Ok(config)
}

/// Refuse a pinned record that makes one of `writes`, each a write kind
/// and a database-qualified collection, or folds into a target
/// `sum_targets` resolves, with no pin of it. A record with no pins passes.
/// `PinnedWrite` names what requires a pin, as the proposer reads it.
pub(in crate::data::executor) fn check_written_pinned<'a>(
    pins: &RedoPins,
    database_id: DatabaseId,
    tenant_id: TenantId,
    writes: impl IntoIterator<Item = (PinnedWrite, &'a str)>,
    sum_targets: &[RedoSumTargets],
) -> Result<(), ConfigPinError> {
    if !pins.pinned() {
        return Ok(());
    }
    let unpinned = |collection: &str| {
        pins.config_named(database_id, tenant_id, collection)
            .is_none()
    };
    if let Some((_, collection)) = writes
        .into_iter()
        .find(|(write, collection)| write.requires_pin() && unpinned(collection))
    {
        return Err(ConfigPinError::Unpinned {
            collection: collection.to_string(),
        });
    }
    // A binding names its target bare. The pin keys it by its qualified
    // name.
    let targets = sum_targets
        .iter()
        .flat_map(|targets| &targets.resolved)
        .filter(|_| PinnedWrite::SumTarget.requires_pin());
    for target in targets {
        let qualified = QualifiedCollection::new(database_id, &target.target_collection);
        if unpinned(qualified.as_str()) {
            return Err(ConfigPinError::Unpinned {
                collection: qualified.as_str().to_string(),
            });
        }
    }
    Ok(())
}

#[cfg(test)]
#[path = "config_pins_tests.rs"]
mod tests;
