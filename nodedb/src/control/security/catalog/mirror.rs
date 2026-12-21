// SPDX-License-Identifier: BUSL-1.1

//! Catalog persistence for the mirror subsystem: `_system.mirror_cut_state`.
//!
//! The table holds one [`MirrorCutState`] per mirror database. Only a
//! committed metadata entry writes it, so every node holds the same row, and
//! a group 0 snapshot carries it.
//!
//! `_system.mirror_pins` holds one [`MirrorPin`] per link that follows a
//! database of this cluster. It replicates the same way.

use nodedb_types::{DatabaseId, MirrorCutState, MirrorPin, MirrorPinState};
use redb::{ReadableDatabase, ReadableTable};

use super::types::{MIRROR_CUT_STATE, MIRROR_PINS, SystemCatalog, catalog_err};

impl SystemCatalog {
    /// Every link's pin.
    pub fn list_mirror_pins(&self) -> crate::Result<Vec<MirrorPin>> {
        let txn = self
            .db
            .begin_read()
            .map_err(|e| catalog_err("mirror_pins begin_read", e))?;
        let table = txn
            .open_table(MIRROR_PINS)
            .map_err(|e| catalog_err("open mirror_pins", e))?;
        let mut pins = Vec::new();
        for row in table
            .iter()
            .map_err(|e| catalog_err("iter mirror_pins", e))?
        {
            let (_, value) = row.map_err(|e| catalog_err("read mirror_pins", e))?;
            pins.push(
                zerompk::from_msgpack(value.value())
                    .map_err(|e| catalog_err("deserialize mirror_pins", e))?,
            );
        }
        Ok(pins)
    }

    /// Store `pin`, merged with the link's row: a late ack moves nothing back,
    /// and a pin that stopped holding stays stopped.
    pub fn raise_mirror_pin(&self, pin: &MirrorPin) -> crate::Result<()> {
        let txn = self
            .db
            .begin_write()
            .map_err(|e| catalog_err("mirror_pins begin_write", e))?;
        {
            let mut table = txn
                .open_table(MIRROR_PINS)
                .map_err(|e| catalog_err("open mirror_pins (raise)", e))?;
            let current: Option<MirrorPin> = table
                .get(pin.link_id)
                .map_err(|e| catalog_err("get mirror_pins (raise)", e))?
                .map(|row| zerompk::from_msgpack(row.value()))
                .transpose()
                .map_err(|e| catalog_err("deserialize mirror_pins (raise)", e))?;
            let next = current.map_or_else(|| pin.clone(), |current| current.merged(pin));
            let bytes = zerompk::to_msgpack_vec(&next)
                .map_err(|e| catalog_err("serialize mirror_pins", e))?;
            table
                .insert(pin.link_id, bytes.as_slice())
                .map_err(|e| catalog_err("insert mirror_pins", e))?;
        }
        txn.commit()
            .map_err(|e| catalog_err("mirror_pins commit", e))
    }

    /// Remove the pin of `link_id`.
    pub fn delete_mirror_pin(&self, link_id: u64) -> crate::Result<()> {
        let txn = self
            .db
            .begin_write()
            .map_err(|e| catalog_err("mirror_pins begin_write (delete)", e))?;
        {
            let mut table = txn
                .open_table(MIRROR_PINS)
                .map_err(|e| catalog_err("open mirror_pins (delete)", e))?;
            table
                .remove(link_id)
                .map_err(|e| catalog_err("remove mirror_pins", e))?;
        }
        txn.commit()
            .map_err(|e| catalog_err("mirror_pins delete commit", e))
    }

    /// Stop every pin that follows the dropped database `database`. The row
    /// stays, so its link's next fetch learns the source dropped.
    pub fn mark_mirror_pins_source_dropped(&self, database: u64) -> crate::Result<()> {
        for pin in self.list_mirror_pins()? {
            if pin.database == database {
                self.raise_mirror_pin(&MirrorPin {
                    state: MirrorPinState::SourceDropped,
                    ..pin
                })?;
            }
        }
        Ok(())
    }

    /// The cut state of a mirror database, or `None` before its first cut.
    pub fn get_mirror_cut_state(
        &self,
        mirror_db_id: DatabaseId,
    ) -> crate::Result<Option<MirrorCutState>> {
        let txn = self
            .db
            .begin_read()
            .map_err(|e| catalog_err("mirror_cut_state begin_read", e))?;
        let table = txn
            .open_table(MIRROR_CUT_STATE)
            .map_err(|e| catalog_err("open mirror_cut_state", e))?;
        let row = table
            .get(mirror_db_id.as_u64())
            .map_err(|e| catalog_err("get mirror_cut_state", e))?;
        let Some(bytes) = row else {
            return Ok(None);
        };
        zerompk::from_msgpack(bytes.value()).map(Some).map_err(|e| {
            catalog_err(
                &format!("deserialize mirror_cut_state db={}", mirror_db_id.as_u64()),
                e,
            )
        })
    }

    /// Store `state` unless the row is already past it, and return whether it
    /// wrote. A replay or a former applier's late state moves nothing back.
    pub fn raise_mirror_cut_state(
        &self,
        mirror_db_id: DatabaseId,
        state: &MirrorCutState,
    ) -> crate::Result<bool> {
        let bytes = zerompk::to_msgpack_vec(state)
            .map_err(|e| catalog_err("serialize mirror_cut_state", e))?;
        let txn = self
            .db
            .begin_write()
            .map_err(|e| catalog_err("mirror_cut_state begin_write", e))?;
        let raised = {
            let mut table = txn
                .open_table(MIRROR_CUT_STATE)
                .map_err(|e| catalog_err("open mirror_cut_state (raise)", e))?;
            let current: Option<MirrorCutState> = table
                .get(mirror_db_id.as_u64())
                .map_err(|e| catalog_err("get mirror_cut_state (raise)", e))?
                .map(|row| zerompk::from_msgpack(row.value()))
                .transpose()
                .map_err(|e| catalog_err("deserialize mirror_cut_state (raise)", e))?;
            let raises = current.is_none_or(|current| state.is_at_or_past(&current));
            if raises {
                table
                    .insert(mirror_db_id.as_u64(), bytes.as_slice())
                    .map_err(|e| catalog_err("insert mirror_cut_state", e))?;
            }
            raises
        };
        txn.commit()
            .map_err(|e| catalog_err("mirror_cut_state commit", e))?;
        Ok(raised)
    }

    /// Forget every cut and position of a mirror that starts over, keeping only
    /// its fence. A copy of a former epoch then skips on every replica.
    pub fn reset_mirror_cut_state(&self, mirror_db_id: DatabaseId) -> crate::Result<()> {
        let fence_epoch = self
            .get_mirror_cut_state(mirror_db_id)?
            .map_or(0, |state| state.fence_epoch);
        let state = MirrorCutState {
            fence_epoch,
            ..MirrorCutState::default()
        };
        let bytes = zerompk::to_msgpack_vec(&state)
            .map_err(|e| catalog_err("serialize mirror_cut_state (reset)", e))?;
        let txn = self
            .db
            .begin_write()
            .map_err(|e| catalog_err("mirror_cut_state begin_write (reset)", e))?;
        {
            let mut table = txn
                .open_table(MIRROR_CUT_STATE)
                .map_err(|e| catalog_err("open mirror_cut_state (reset)", e))?;
            table
                .insert(mirror_db_id.as_u64(), bytes.as_slice())
                .map_err(|e| catalog_err("insert mirror_cut_state (reset)", e))?;
        }
        txn.commit()
            .map_err(|e| catalog_err("mirror_cut_state reset commit", e))
    }

    /// Remove the cut state of a database that no longer follows a source.
    pub fn delete_mirror_cut_state(&self, mirror_db_id: DatabaseId) -> crate::Result<()> {
        let txn = self
            .db
            .begin_write()
            .map_err(|e| catalog_err("mirror_cut_state begin_write (delete)", e))?;
        {
            let mut table = txn
                .open_table(MIRROR_CUT_STATE)
                .map_err(|e| catalog_err("open mirror_cut_state (delete)", e))?;
            table
                .remove(mirror_db_id.as_u64())
                .map_err(|e| catalog_err("remove mirror_cut_state", e))?;
        }
        txn.commit()
            .map_err(|e| catalog_err("mirror_cut_state delete commit", e))
    }
}

#[cfg(test)]
#[path = "mirror_tests.rs"]
mod tests;
