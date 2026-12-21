// SPDX-License-Identifier: BUSL-1.1

//! The config content a committed redo's proposer pins for its validate.
//!
//! The pin set is one config pin per written collection and per
//! materialized-sum target the redo folds into, plus the CRS set pin. The
//! read set needs no pin: the validate reads no config of it.
//!
//! A core refuses a pinned redo that leaves a document-row write, a KV-row
//! write or a sum target unpinned. So such a collection with no active committed catalog
//! row refuses the commit here, with SQLSTATE `42P01`. Any other written
//! collection, such as a graph edge collection, is pinned when it has a
//! row and skipped when it has none. `PinnedWrite` holds that one rule.
//!
//! A RESTORE re-issue pins from the committed row, active or not. A
//! soft-dropped collection keeps its rows for UNDROP, and a RESTORE or a
//! mirror bootstrap re-issues them. A restored name with no committed row
//! still refuses the commit.

use std::collections::BTreeMap;

use nodedb_physical::physical_plan::{ConfigPinKey, PinnedWrite, RedoPins, RedoSumTargets};
use nodedb_types::{CollectionKey, QualifiedCollection};

use crate::control::security::catalog::SystemCatalog;
use crate::control::state::SharedState;
use crate::control::state::config_pin_cache::ConfigPinCache;
use crate::types::{DatabaseId, TenantId};

/// The pins of a redo whose pinned names are `names`, from this node's
/// catalog.
pub fn redo_pins<'a, 'r>(
    state: &SharedState,
    scope: PinScope,
    names: PinnedNames<'r, impl IntoIterator<Item = &'a str>>,
) -> crate::Result<RedoPins> {
    pins_from_catalog(
        &state.config_pins,
        state.credentials.catalog(),
        scope,
        names,
    )
}

/// The names a redo's pins derive from.
pub struct PinnedNames<'r, W> {
    /// Every written user collection, database-qualified. It names no
    /// array: an array has no document config.
    pub written: W,
    /// The written names whose writes require a pin, as
    /// `pin_required_collections` names them.
    pub required: &'r [String],
    /// The written names a RESTORE batch re-issues, as
    /// `restored_collections` names them. Each requires a pin from its
    /// committed row, active or not.
    pub restored: &'r [String],
    /// The materialized-sum targets the redo folds into. Each requires a
    /// pin.
    pub sum_targets: &'r [RedoSumTargets],
}

/// What one key's pin requires.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
enum PinNeed {
    /// Pinned when an active row holds it, skipped otherwise.
    #[default]
    Optional,
    /// An active row must hold it.
    Required,
    /// A committed row must hold it, active or not.
    Restored,
}

/// The database and tenant a redo's pins key under.
#[derive(Debug, Clone, Copy)]
pub struct PinScope {
    pub database_id: DatabaseId,
    pub tenant_id: TenantId,
}

/// [`redo_pins`] over `catalog` through `cache`.
///
/// A name whose write requires a pin, or a sum target, with no active
/// committed row refuses the commit. A restored name with no committed row
/// refuses it too. Any other name with no row, such as a graph edge
/// collection, takes no pin.
pub(crate) fn pins_from_catalog<'a, 'r>(
    cache: &ConfigPinCache,
    catalog: &SystemCatalog,
    scope: PinScope,
    names: PinnedNames<'r, impl IntoIterator<Item = &'a str>>,
) -> crate::Result<RedoPins> {
    let PinScope {
        database_id,
        tenant_id,
    } = scope;
    let PinnedNames {
        written,
        required,
        restored,
        sum_targets,
    } = names;
    let key = |collection: String| ConfigPinKey {
        database_id,
        tenant_id,
        collection,
    };
    // Each key maps to what its pin requires.
    let mut keys: BTreeMap<ConfigPinKey, PinNeed> = BTreeMap::new();
    for name in written {
        keys.entry(key(name.to_owned())).or_default();
    }
    // Every name in `required` is a write whose `PinnedWrite` requires a
    // pin.
    for name in required {
        *keys.entry(key(name.clone())).or_default() = PinNeed::Required;
    }
    // A restored name is written by no other plan of the redo, so the
    // RESTORE's rule holds for it.
    for name in restored {
        *keys.entry(key(name.clone())).or_default() = PinNeed::Restored;
    }
    // A binding names its target bare. The core keys the target's config
    // by its qualified name. A fold writes the target's active row.
    for target in sum_targets.iter().flat_map(|targets| &targets.resolved) {
        let name = QualifiedCollection::new(database_id, &target.target_collection)
            .as_str()
            .to_owned();
        if PinnedWrite::SumTarget.requires_pin() {
            keys.insert(key(name), PinNeed::Required);
        } else {
            keys.entry(key(name)).or_default();
        }
    }
    let mut configs = Vec::with_capacity(keys.len());
    for (key, need) in &keys {
        let pin = match need {
            PinNeed::Optional | PinNeed::Required => cache.config_pin(catalog, key)?,
            PinNeed::Restored => cache.restore_pin(catalog, key)?,
        };
        match (pin, need) {
            (Some(pin), _) => configs.push(pin),
            (None, PinNeed::Required | PinNeed::Restored) => return Err(unpinnable(key)),
            (None, PinNeed::Optional) => {}
        }
    }
    Ok(RedoPins {
        configs,
        crs: Some(cache.crs_pin(catalog)?),
    })
}

/// The refusal of a commit that writes or folds into `key`'s collection,
/// which no committed catalog row its rule admits holds. It names the
/// collection the user wrote.
fn unpinnable(key: &ConfigPinKey) -> crate::Error {
    let collection = CollectionKey::from_qualified_str(key.database_id, &key.collection)
        .map_or_else(|_| key.collection.clone(), |name| name.name().to_owned());
    crate::Error::CollectionNotFound {
        tenant_id: key.tenant_id,
        collection,
    }
}

#[cfg(test)]
#[path = "pins_tests.rs"]
mod tests;
