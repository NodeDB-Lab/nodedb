// SPDX-License-Identifier: BUSL-1.1

//! Resolve the restored cells of one array into their redo sub-record.
//!
//! A RESTORE re-issues every backed-up cell version at its own system time.
//! It is a write in the Calvin sequence, and it erases no history. A
//! destination coordinate can hold a version or a delete above the backup's
//! newest one: a write after the backup that `FORCE` overrode, or a delete
//! sequenced before the RESTORE. The resolve reads the destination at the
//! transaction's turn, before any version of the batch installs. For each
//! such coordinate it adds the backup's newest version once more, stamped
//! one above the destination's newest version and at least the
//! transaction's ordinal. A backed-up tombstone or erasure is not added again
//! when the destination already holds the coordinate absent. The current
//! read then answers the backup's state. A read at a cut below that stamp
//! answers as the destination held it. The sub-record carries every stamp,
//! so every replica and every replay installs the same versions.

use std::collections::BTreeMap;

use nodedb_array::types::coord::value::CoordValue;
use nodedb_physical::physical_plan::{MetaOp, PhysicalPlan, RestoredArrayCells};
use nodedb_wal::record::RecordType;

use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::wal_replay::ArrayOpen;
use crate::engine::array::store::ArrayStore;
use crate::engine::array::wal::{ArrayDeleteCell, ArrayPutCell};
use crate::wal::{ArrayRestoreRedo, RedoSubRecord};

use super::restore_reassert::RestoreScope;

/// The newest backed-up version of one restored coordinate.
enum NewestCell<'a> {
    Put(&'a ArrayPutCell),
    Delete(&'a ArrayDeleteCell),
}

impl NewestCell<'_> {
    fn stamp(&self) -> i64 {
        match self {
            Self::Put(put) => put.system_from_ms,
            Self::Delete(delete) => delete.system_from_ms,
        }
    }

    fn coord(&self) -> &Vec<CoordValue> {
        match self {
            Self::Put(put) => &put.coord,
            Self::Delete(delete) => &delete.coord,
        }
    }
}

fn array_error(array: &str, e: impl std::fmt::Display) -> crate::Error {
    crate::Error::Internal {
        detail: format!("restore resolve: read the destination cells of array '{array}': {e}"),
    }
}

fn encode_error(array: &str, e: impl std::fmt::Display) -> crate::Error {
    crate::Error::Serialization {
        format: "msgpack".into(),
        detail: format!("restore resolve: encode a coordinate of array '{array}': {e}"),
    }
}

/// Keep `candidate` in `newest` when it is the newest version of its
/// coordinate seen so far.
fn keep_newest<'a>(
    newest: &mut BTreeMap<Vec<u8>, NewestCell<'a>>,
    array: &str,
    candidate: NewestCell<'a>,
) -> crate::Result<()> {
    let key = zerompk::to_msgpack_vec(candidate.coord()).map_err(|e| encode_error(array, e))?;
    let newer = newest
        .get(&key)
        .is_none_or(|held| held.stamp() <= candidate.stamp());
    if newer {
        newest.insert(key, candidate);
    }
    Ok(())
}

/// The versions that set each coordinate of `redo` to its newest backed-up
/// version again, read against `store`, the destination (see the module
/// doc).
fn reasserted(
    store: &ArrayStore,
    redo: &ArrayRestoreRedo,
    scope: RestoreScope,
) -> crate::Result<(Vec<ArrayPutCell>, Vec<ArrayDeleteCell>)> {
    let array = redo.array_id.name.as_str();
    let mut newest: BTreeMap<Vec<u8>, NewestCell<'_>> = BTreeMap::new();
    for put in &redo.puts {
        keep_newest(&mut newest, array, NewestCell::Put(put))?;
    }
    for delete in &redo.deletes {
        keep_newest(&mut newest, array, NewestCell::Delete(delete))?;
    }
    let mut puts = Vec::new();
    let mut deletes = Vec::new();
    for version in newest.into_values() {
        let dest_newest = store
            .newest_cell_stamp(version.coord())
            .map_err(|e| array_error(array, e))?;
        let Some(stamp) = scope.reassert_stamp(version.stamp(), dest_newest) else {
            continue;
        };
        match version {
            NewestCell::Put(put) => puts.push(ArrayPutCell {
                system_from_ms: stamp,
                ..put.clone()
            }),
            NewestCell::Delete(delete) => {
                // A coordinate the destination already holds absent stays
                // as it is.
                let live = store
                    .contains_cell(&delete.coord)
                    .map_err(|e| array_error(array, e))?;
                if live {
                    deletes.push(ArrayDeleteCell {
                        system_from_ms: stamp,
                        ..delete.clone()
                    });
                }
            }
        }
    }
    Ok((puts, deletes))
}

impl CoreLoop {
    /// Open on this core every array a RESTORE batch among `plans` restores
    /// cells of, so the resolve reads its destination versions. An array
    /// this core has not opened since it booted opens from the catalog.
    ///
    /// `Err` when the catalog holds no such array, or it cannot be opened.
    pub(super) fn open_restored_arrays(&mut self, plans: &[PhysicalPlan]) -> crate::Result<()> {
        for plan in plans {
            let PhysicalPlan::Meta(MetaOp::RestoreRedo(batch)) = plan else {
                continue;
            };
            self.open_restored_batch_arrays(batch)?;
        }
        Ok(())
    }

    /// Open every array a single `RestoreRedo` batch restores cells of.
    pub(super) fn open_restored_batch_arrays(
        &mut self,
        batch: &nodedb_physical::physical_plan::RestoredRedo,
    ) -> crate::Result<()> {
        for cells in &batch.arrays {
            match self.ensure_array_open_for_replay(&cells.array_id)? {
                ArrayOpen::Ready => {}
                ArrayOpen::NoCatalogEntry => {
                    return Err(crate::Error::Internal {
                        detail: format!(
                            "restore resolve: array '{}' has no catalog entry on this node",
                            cells.array_id.name
                        ),
                    });
                }
            }
        }
        Ok(())
    }

    /// The sub-record of the restored cells `cells`: every backed-up version,
    /// and the versions that set the backup's state again above the
    /// destination's newer ones.
    ///
    /// `Err` when the payload is no restored array, names another array
    /// than `cells`, or the array is not open on this core.
    pub(super) fn resolve_restored_array(
        &self,
        scope: RestoreScope,
        cells: &RestoredArrayCells,
    ) -> crate::Result<RedoSubRecord> {
        let mut redo =
            ArrayRestoreRedo::decode(&cells.redo).ok_or_else(|| crate::Error::Serialization {
                format: "msgpack".into(),
                detail: format!(
                    "restore resolve: the cells of array '{}' are no restored array",
                    cells.array_id.name
                ),
            })?;
        if redo.array_id != cells.array_id {
            return Err(crate::Error::Internal {
                detail: format!(
                    "restore resolve: a batch names array '{}' and carries the cells of '{}'",
                    cells.array_id.name, redo.array_id.name
                ),
            });
        }
        let store = self.array_engine.store(&redo.array_id)?;
        let (puts, deletes) = reasserted(store, &redo, scope)?;
        redo.puts.extend(puts);
        redo.deletes.extend(deletes);
        Ok(RedoSubRecord {
            record_type: RecordType::ArrayPut as u32,
            payload: redo.encode()?,
        })
    }
}

#[cfg(test)]
#[path = "restore_array_tests.rs"]
mod tests;
