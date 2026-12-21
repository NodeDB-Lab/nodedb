// SPDX-License-Identifier: BUSL-1.1

//! What the install of a resolved timeseries ingest stores, known before it
//! installs.
//!
//! The install and the preview share every step that decides a landed row:
//! the schema fit, the schema the memtable evolves to, each row's landing
//! values, the system-time stamp, and the image each landed row records.
//! The preview runs them against the live memtable's schema.
//!
//! An earlier ingest of the same slice into the same collection evolves
//! that schema before this install runs. The preview need not apply it: the
//! later ingest resolved against the schema the earlier one resolved to, so
//! the earlier one's columns lead the later one's, and the live schema
//! evolved by both is the live schema evolved by the later one alone.
//!
//! Two inputs exist only at the install:
//! - the live schema, when a write outside the slice evolves it between
//!   the stage and the install;
//! - the system-time ordinal a by-name row stores, which the install takes
//!   from its log entry. Only a bitemporal row shows it.

use crate::data::executor::core_loop::CoreLoop;
use crate::engine::timeseries::columnar_memtable::{ColumnValue, ColumnarSchema};
use crate::engine::timeseries::resolved_ingest::ResolvedTsBatch;
use crate::types::{DatabaseId, TenantId};

use super::ingest_dispatch::TimeseriesApplyMode;
use super::ingest_resolved_fit::{CollKey, SchemaFit, fit_against, landing_values};

/// Stamp every landing row's system-time column with `system_ordinal`. A
/// clone copy keeps the ordinal each row carries. Returns the carried
/// ordinals, which the install folds into the shared clock.
pub(super) fn stamp_system_ordinal(
    schema: &ColumnarSchema,
    carried_system: bool,
    row_values: &mut [Option<Vec<ColumnValue>>],
    system_ordinal: i64,
) -> Vec<i64> {
    let mut carried = Vec::new();
    let Some(system_idx) = schema.ts_system_idx() else {
        return carried;
    };
    for values in row_values.iter_mut().flatten() {
        let Some(cell) = values.get_mut(system_idx) else {
            continue;
        };
        if carried_system && let ColumnValue::Int64(ordinal) = *cell {
            carried.push(ordinal);
            continue;
        }
        *cell = ColumnValue::Int64(system_ordinal);
    }
    carried
}

/// The image of each landed row, in row order. An exact fit stored the
/// values its resolve imaged. A by-name fit's images are `by_name`, rendered
/// from the live schema.
pub(super) fn landed_images<'a>(
    batch: &'a ResolvedTsBatch,
    landed: &[usize],
    by_name: Option<&'a [Vec<u8>]>,
) -> Vec<&'a [u8]> {
    match by_name {
        None => landed
            .iter()
            .filter_map(|position| batch.rows.get(*position))
            .map(|row| row.image.as_slice())
            .collect(),
        Some(rendered) => rendered.iter().map(Vec::as_slice).collect(),
    }
}

/// What the committed-redo install of a resolved batch stores.
pub(in crate::data::executor) struct ResolvedPreview {
    /// The image of each row it lands, in row order, as a scan reads it.
    pub images: Vec<Vec<u8>>,
    /// The lines the batch's resolve rejected and the rows the install
    /// rejects for a type conflict, as the install counts them.
    pub rejected: u64,
}

impl CoreLoop {
    /// What the committed-redo install of the resolved batch `payload` into
    /// `collection` stores. Changes nothing.
    pub(in crate::data::executor) fn preview_resolved_ingest_images(
        &self,
        database_id: DatabaseId,
        tid: TenantId,
        collection: &str,
        payload: &[u8],
    ) -> crate::Result<ResolvedPreview> {
        let batch = ResolvedTsBatch::from_bytes(payload)?;
        let key: CollKey = (database_id, tid, collection.to_string());
        let live = self.columnar_memtables.get(&key).map(|mt| mt.schema());
        let fit = fit_against(live, &batch);
        let mut schema = match live {
            Some(live) => live.clone(),
            None => self.resolved_memtable_schema(&key, &batch),
        };
        for (name, column_type) in &batch.columns {
            schema.evolve(name.clone(), *column_type);
        }
        let mut row_values = landing_values(fit, &schema, &batch);
        let system_ordinal = self.ts_batch_ordinal(TimeseriesApplyMode::RedoInstall, batch.now_ms);
        stamp_system_ordinal(
            &schema,
            batch.carried_system,
            &mut row_values,
            system_ordinal,
        );
        let landed: Vec<usize> = row_values
            .iter()
            .enumerate()
            .filter(|(_, values)| values.is_some())
            .map(|(position, _)| position)
            .collect();
        let by_name = match fit {
            SchemaFit::Exact => None,
            SchemaFit::ByName => Some(self.by_name_images(&schema, &row_values)?),
        };
        let conflicts = (batch.rows.len() - landed.len()) as u64;
        // The install records only the images a row carries.
        let images = landed_images(&batch, &landed, by_name.as_deref())
            .into_iter()
            .filter(|image| !image.is_empty())
            .map(<[u8]>::to_vec)
            .collect();
        Ok(ResolvedPreview {
            images,
            rejected: batch.rejected.saturating_add(conflicts),
        })
    }
}

#[cfg(test)]
#[path = "ingest_resolved_preview_tests.rs"]
mod tests;
