// SPDX-License-Identifier: BUSL-1.1

//! The configs a pinned record's validate judges under.
//!
//! A pin's raw bytes must hash to its digest before the view trusts the
//! pin. Every replica refuses a malformed pin, whatever config it holds.
//! Each pin hashes at most once per record.
//!
//! A pin whose digest equals the core's current config digest then reads
//! the current config and decodes nothing. Any other pin decodes once, on
//! its first lookup, and the view keeps the decoded config for the record.
//! A digest of 0 never matches, so a config built outside a `Register`
//! always decodes the pin.
//!
//! A decoded config judges by the pinned rules but reads stored rows in
//! the core's current storage mode: the stored bytes are in that mode.
//!
//! Row bodies derive under a second decoded config, the install config, in
//! the validate and the install alike. It keeps the pin's storage mode when
//! `current` matches its kind or is absent. Otherwise it takes `current`'s
//! mode: a CONVERT applies in data-log order.

use std::cell::OnceCell;
use std::mem::size_of;
use std::sync::Arc;

use nodedb_crs::CustomCrsSet;
use nodedb_physical::physical_plan::{ConfigPin, CrsPin, RedoPins, pin_digest};

use crate::data::executor::core_loop::doc_config_key::DocConfigRef;
use crate::data::executor::core_loop::state_types::DocConfigs;
use crate::engine::document::store::CollectionConfig;
use crate::types::{DatabaseId, TenantId};

use super::config_pins::{
    ConfigPinError, check_config_pin_hash, check_crs_pin_hash, judged_config_from_pin,
};

/// The judged view of one pinned record.
pub(in crate::data::executor) struct JudgedConfigs {
    pins: RedoPins,
    /// The decoded config of each pin in `pins.configs`, at its index.
    decoded: Vec<OnceCell<CollectionConfig>>,
    /// The decoded config each pin's install derives row bodies under, at
    /// its index.
    installed: Vec<OnceCell<CollectionConfig>>,
    /// The hash of each pin's raw wire bytes, at its index, once a lookup
    /// read it.
    hashed: Vec<OnceCell<u64>>,
    /// The CRS set the record judges under: the core's current set when
    /// the pin matches it, else the pin's decoded set.
    crs: Arc<CustomCrsSet>,
    /// Whether `crs` is the pin's decoded set.
    crs_decoded: bool,
    /// The first pin that did not decode. The validate refuses with it.
    failed: OnceCell<ConfigPinError>,
}

impl JudgedConfigs {
    /// The view of a record pinned with `pins`. The core's CRS set is
    /// `current_crs`, with digest `current_crs_digest`. `None` for a record
    /// with no pins. `Err` when the CRS pin does not decode.
    pub(in crate::data::executor) fn open(
        pins: &RedoPins,
        current_crs: &Arc<CustomCrsSet>,
        current_crs_digest: u64,
    ) -> Result<Option<Self>, ConfigPinError> {
        let Some(crs_pin) = pins.crs.as_ref() else {
            return Ok(None);
        };
        check_crs_pin_hash(crs_pin, pin_digest(crs_pin.bytes.as_slice()))?;
        let (crs, crs_decoded) = if current_crs_digest != 0 && current_crs_digest == crs_pin.digest
        {
            (Arc::clone(current_crs), false)
        } else {
            (Arc::new(decode_crs(crs_pin)?), true)
        };
        Ok(Some(Self {
            pins: pins.clone(),
            decoded: pins.configs.iter().map(|_| OnceCell::new()).collect(),
            installed: pins.configs.iter().map(|_| OnceCell::new()).collect(),
            hashed: pins.configs.iter().map(|_| OnceCell::new()).collect(),
            crs,
            crs_decoded,
            failed: OnceCell::new(),
        }))
    }

    /// The config the validate reads for `collection`, of `database_id` and
    /// `tenant_id`. A collection with no pin reads its current config.
    pub(in crate::data::executor) fn config<'a>(
        &'a self,
        doc_configs: &'a DocConfigs,
        database_id: DatabaseId,
        tenant_id: TenantId,
        collection: &str,
    ) -> Option<&'a CollectionConfig> {
        let current = doc_configs.get(&DocConfigRef {
            database_id,
            tenant_id,
            collection,
        });
        let Some(index) = self.pins.position_named(database_id, tenant_id, collection) else {
            return current;
        };
        if let Some(decoded) = self.decoded[index].get() {
            return Some(decoded);
        }
        let pin = &self.pins.configs[index];
        let derived = *self.hashed[index].get_or_init(|| pin_digest(pin.wire.as_slice()));
        if let Err(error) = check_config_pin_hash(pin, derived) {
            self.refuse(error);
            return current;
        }
        if let Some(config) = current
            && config.digest != 0
            && config.digest == pin.digest
        {
            return Some(config);
        }
        match judged_for_validate(current, pin, derived) {
            Ok(config) => Some(self.decoded[index].get_or_init(|| config)),
            Err(error) => {
                self.refuse(error);
                current
            }
        }
    }

    /// The install config: the one `collection`'s row bodies derive under. A
    /// collection with no pin reads its current config. `Err` when its pin
    /// does not decode.
    pub(in crate::data::executor) fn install_config<'a>(
        &'a self,
        doc_configs: &'a DocConfigs,
        database_id: DatabaseId,
        tenant_id: TenantId,
        collection: &str,
    ) -> Result<Option<&'a CollectionConfig>, ConfigPinError> {
        let current = doc_configs.get(&DocConfigRef {
            database_id,
            tenant_id,
            collection,
        });
        match self.pins.position_named(database_id, tenant_id, collection) {
            Some(index) => self.install_config_at(index, current),
            None => Ok(current),
        }
    }

    /// The install config of the pin at `index`, over `current`, the
    /// core's config of the pin's key.
    fn install_config_at<'a>(
        &'a self,
        index: usize,
        current: Option<&'a CollectionConfig>,
    ) -> Result<Option<&'a CollectionConfig>, ConfigPinError> {
        if let Some(installed) = self.installed[index].get() {
            return Ok(Some(installed));
        }
        let pin = &self.pins.configs[index];
        let derived = *self.hashed[index].get_or_init(|| pin_digest(pin.wire.as_slice()));
        check_config_pin_hash(pin, derived)?;
        if let Some(config) = current
            && config.digest != 0
            && config.digest == pin.digest
        {
            return Ok(Some(config));
        }
        let config = judged_for_install(current, pin, derived)?;
        Ok(Some(self.installed[index].get_or_init(|| config)))
    }

    /// Derive the install config of every pin. A pin that does not decode
    /// is kept as the refusal, so the validate refuses before any write.
    pub(in crate::data::executor) fn prime_install(&self, doc_configs: &DocConfigs) {
        for (index, pin) in self.pins.configs.iter().enumerate() {
            let current = doc_configs.get(&DocConfigRef {
                database_id: pin.key.database_id,
                tenant_id: pin.key.tenant_id,
                collection: &pin.key.collection,
            });
            if let Err(error) = self.install_config_at(index, current) {
                self.refuse(error);
            }
        }
    }

    /// Keep `error` as the record's refusal, unless one is kept already.
    /// The validate refuses at its end. Until then its checks read the
    /// current config, and their verdict is discarded.
    fn refuse(&self, error: ConfigPinError) {
        self.failed.get_or_init(|| error);
    }

    /// The CRS set the record judges under.
    pub(in crate::data::executor) fn crs(&self) -> &Arc<CustomCrsSet> {
        &self.crs
    }

    /// The first pin that did not decode, if one did not.
    pub(in crate::data::executor) fn take_failure(&mut self) -> Option<ConfigPinError> {
        self.failed.take()
    }

    /// The RAM the view holds: each pin once, as its wire bytes, plus the
    /// estimate of each config and CRS set it decoded.
    pub(in crate::data::executor) fn resident_bytes(&self) -> usize {
        let cell_bytes = |cell: &OnceCell<CollectionConfig>, wire_len: usize| {
            cell.get()
                .map_or(0, |config| decoded_config_bytes(config, wire_len))
        };
        let configs: usize = self
            .pins
            .configs
            .iter()
            .zip(self.decoded.iter().zip(&self.installed))
            .map(|(pin, (decoded, installed))| {
                size_of::<Arc<ConfigPin>>()
                    + size_of::<ConfigPin>()
                    + pin.key.collection.len()
                    + pin.wire.len()
                    + 2 * size_of::<OnceCell<CollectionConfig>>()
                    + size_of::<OnceCell<u64>>()
                    + cell_bytes(decoded, pin.wire.len())
                    + cell_bytes(installed, pin.wire.len())
            })
            .sum();
        let crs = self.pins.crs.as_ref().map_or(0, |pin| {
            let decoded = if self.crs_decoded {
                size_of::<CustomCrsSet>() + pin.bytes.len()
            } else {
                0
            };
            size_of::<CrsPin>() + pin.bytes.len() + decoded
        });
        size_of::<Self>() + configs + crs
    }

    /// How many configs the view decoded.
    #[cfg(test)]
    pub(in crate::data::executor) fn decoded_configs(&self) -> usize {
        self.decoded
            .iter()
            .filter(|cell| cell.get().is_some())
            .count()
    }

    /// How many install configs the view decoded.
    #[cfg(test)]
    pub(in crate::data::executor) fn installed_configs(&self) -> usize {
        self.installed
            .iter()
            .filter(|cell| cell.get().is_some())
            .count()
    }
}

/// The estimate of a decoded config whose pin carried `wire_len` bytes.
/// It sums the config's size, the wire bytes its strings came from, and
/// the heap slots of every list it holds.
fn decoded_config_bytes(config: &CollectionConfig, wire_len: usize) -> usize {
    fn slots<T>(list: &[T], capacity: usize) -> usize {
        capacity.max(list.len()) * size_of::<T>()
    }
    let enforcement = &config.enforcement;
    let guards: usize = config
        .type_guards
        .iter()
        .map(|guard| guard.collection.len() + guard.field.len() + guard.type_text.len())
        .sum();
    let checks: usize = config
        .check_constraints
        .iter()
        .map(|check| check.name.len() + check.check_sql.len())
        .sum();
    let index_names: usize = config
        .index_paths
        .iter()
        .map(|path| path.name.len() + path.path.len())
        .sum();
    size_of::<CollectionConfig>()
        + wire_len
        + config.name.len()
        + slots(&config.type_guards, config.type_guards.capacity())
        + guards
        + slots(
            &config.check_constraints,
            config.check_constraints.capacity(),
        )
        + checks
        + slots(&config.index_paths, config.index_paths.capacity())
        + index_names
        + slots(&config.declared_columns, config.declared_columns.capacity())
        + slots(&config.vector_fields, config.vector_fields.capacity())
        + slots(
            &enforcement.state_constraints,
            enforcement.state_constraints.capacity(),
        )
        + slots(
            &enforcement.transition_checks,
            enforcement.transition_checks.capacity(),
        )
        + slots(
            &enforcement.materialized_sum_sources,
            enforcement.materialized_sum_sources.capacity(),
        )
        + slots(
            &enforcement.generated_columns,
            enforcement.generated_columns.capacity(),
        )
        + slots(&enforcement.type_guards, enforcement.type_guards.capacity())
        + slots(
            &enforcement.check_constraints,
            enforcement.check_constraints.capacity(),
        )
}

/// The config `pin` fixes over `current`, reading stored rows in the
/// current storage mode.
fn judged_for_validate(
    current: Option<&CollectionConfig>,
    pin: &ConfigPin,
    derived: u64,
) -> Result<CollectionConfig, ConfigPinError> {
    let mut judged = judged_config_from_pin(current, pin, derived)?;
    if let Some(current) = current {
        judged.storage_mode = current.storage_mode.clone();
    }
    Ok(judged)
}

/// The config an install derives row bodies under: `pin` over `current`.
/// It keeps the pin's storage mode when `current` matches its kind or is
/// absent (e.g., a soft-dropped collection).
fn judged_for_install(
    current: Option<&CollectionConfig>,
    pin: &ConfigPin,
    derived: u64,
) -> Result<CollectionConfig, ConfigPinError> {
    let mut judged = judged_config_from_pin(current, pin, derived)?;
    let current_mode = current.map(|config| &config.storage_mode);
    let pinned_kind = std::mem::discriminant(&judged.storage_mode);
    let same_kind = match current_mode {
        Some(mode) => std::mem::discriminant(mode) == pinned_kind,
        None => true,
    };
    if !same_kind {
        judged.storage_mode = current_mode.cloned().unwrap_or_default();
    }
    Ok(judged)
}

/// The CRS set `pin` carries. Its bytes passed [`check_crs_pin_hash`].
fn decode_crs(pin: &CrsPin) -> Result<CustomCrsSet, ConfigPinError> {
    zerompk::from_msgpack(pin.bytes.as_slice()).map_err(|e| ConfigPinError::CrsUndecodable {
        detail: e.to_string(),
    })
}

#[cfg(test)]
#[path = "judged_configs_tests.rs"]
mod tests;
