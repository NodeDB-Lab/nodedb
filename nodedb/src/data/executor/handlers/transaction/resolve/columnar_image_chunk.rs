// SPDX-License-Identifier: BUSL-1.1

//! Bounded chunking and staged row-image encoding for [`super::columnar_image`].

use nodedb_columnar::pk_index::encode_pk;
use nodedb_types::columnar::{
    COLUMNAR_IMAGE_KIND, ColumnarImageWalRecord, ColumnarImageWalRow, ColumnarSchema,
};
use nodedb_types::value::Value;
use nodedb_wal::record::RecordType;

use super::columnar_image::ColumnarCollectionImages;
use super::sink::{MsgpackArrayBudget, OpSink, msgpack_encoded_len};
use crate::data::executor::handlers::columnar_row_key::ColumnarKeyColumns;
use crate::data::executor::handlers::columnar_write::row_values_to_object;
use crate::data::executor::handlers::transaction::overlay::{Staged, decode_staged_row};
use crate::wal::RedoSubRecord;

/// Bounded chunk emitter for `ColumnarImageWalRecord`s of one pass.
pub(super) struct ColumnarChunkWriter<'a> {
    collection: &'a str,
    schema_bytes: Vec<u8>,
    max_bytes: Option<usize>,
    budget: Option<MsgpackArrayBudget>,
    rows: Vec<ColumnarImageWalRow>,
}

impl<'a> ColumnarChunkWriter<'a> {
    pub(super) fn new(
        collection: &'a str,
        schema_bytes: &[u8],
        max_bytes: Option<usize>,
    ) -> crate::Result<Self> {
        let budget = match max_bytes {
            Some(limit) => Some(Self::make_budget(collection, schema_bytes, limit)?),
            None => None,
        };
        Ok(Self {
            collection,
            schema_bytes: schema_bytes.to_vec(),
            max_bytes,
            budget,
            rows: Vec::new(),
        })
    }

    fn make_budget(
        collection: &str,
        schema_bytes: &[u8],
        max_bytes: usize,
    ) -> crate::Result<MsgpackArrayBudget> {
        let empty = encode_columnar_image_record(&ColumnarImageWalRecord {
            kind: COLUMNAR_IMAGE_KIND.to_string(),
            collection: collection.to_string(),
            schema_bytes: schema_bytes.to_vec(),
            rows: Vec::new(),
        })?;
        Ok(MsgpackArrayBudget::new(empty.len(), max_bytes))
    }

    pub(super) fn push(
        &mut self,
        row: ColumnarImageWalRow,
        ops: &mut dyn OpSink,
    ) -> crate::Result<()> {
        if self.budget.is_some() {
            let row_bytes = msgpack_encoded_len(&row, "columnar image row", self.collection)?;
            if let Some(budget) = self.budget.as_ref()
                && !self.rows.is_empty()
                && !budget.fits_next(self.rows.len(), row_bytes)
            {
                self.flush(ops)?;
            }
            if let Some(budget) = self.budget.as_mut() {
                budget.add(row_bytes);
            }
        }
        self.rows.push(row);
        Ok(())
    }

    pub(super) fn flush(&mut self, ops: &mut dyn OpSink) -> crate::Result<()> {
        if self.rows.is_empty() {
            return Ok(());
        }
        let had_schema = !self.schema_bytes.is_empty();
        let record = ColumnarImageWalRecord {
            kind: COLUMNAR_IMAGE_KIND.to_string(),
            collection: self.collection.to_string(),
            schema_bytes: std::mem::take(&mut self.schema_bytes),
            rows: std::mem::take(&mut self.rows),
        };
        ops.push(RedoSubRecord {
            record_type: RecordType::TimeseriesBatch as u32,
            payload: encode_columnar_image_record(&record)?,
        });
        if let Some(limit) = self.max_bytes {
            if had_schema {
                self.budget = Some(Self::make_budget(self.collection, &[], limit)?);
            } else if let Some(budget) = self.budget.as_mut() {
                budget.reset();
            }
        }
        Ok(())
    }
}

fn encode_columnar_image_record(record: &ColumnarImageWalRecord) -> crate::Result<Vec<u8>> {
    zerompk::to_msgpack_vec(record).map_err(|e| crate::Error::Serialization {
        format: "msgpack".into(),
        detail: format!("columnar image record for '{}': {e}", record.collection),
    })
}

pub(super) fn decode_staged_values<'a>(
    collection: &str,
    schema: Option<&'a ColumnarSchema>,
    surrogate: u32,
    body: &[u8],
) -> crate::Result<(&'a ColumnarSchema, Vec<Value>)> {
    let schema = schema.ok_or_else(|| crate::Error::Internal {
        detail: format!(
            "columnar resolve: '{collection}' has a staged row (surrogate {surrogate}) but no \
             engine schema on this core"
        ),
    })?;
    let values = decode_staged_row(body).ok_or_else(|| crate::Error::Internal {
        detail: format!(
            "columnar resolve: staged row of '{collection}' (surrogate {surrogate}) does not \
             decode"
        ),
    })?;
    if values.len() != schema.columns.len() {
        return Err(crate::Error::Internal {
            detail: format!(
                "columnar resolve: staged row of '{collection}' (surrogate {surrogate}) has {} \
                 values for {} columns",
                values.len(),
                schema.columns.len()
            ),
        });
    }
    Ok((schema, values))
}

pub(super) fn pks_equal(
    collection: &str,
    schema: &ColumnarSchema,
    surrogate: u32,
    prior_pk_msgpack: &[u8],
    values: &[Value],
) -> crate::Result<bool> {
    let prior = nodedb_types::value_from_msgpack(prior_pk_msgpack).map_err(|e| {
        crate::Error::Serialization {
            format: "msgpack".into(),
            detail: format!("columnar base key of '{collection}' (surrogate {surrogate}): {e}"),
        }
    })?;
    let image_pk = ColumnarKeyColumns::require(schema, "resolve")?.key_of(values, collection)?;
    Ok(encode_pk(&image_pk) == encode_pk(&prior))
}

pub(super) fn values_to_image_msgpack(
    collection: &str,
    schema: &ColumnarSchema,
    values: &mut [Value],
    system_from: Option<i64>,
) -> crate::Result<Vec<u8>> {
    if let (Some(stamp), Some(ts_idx)) = (system_from, schema.ts_system_idx())
        && let Some(cell) = values.get_mut(ts_idx)
    {
        *cell = Value::Integer(stamp);
    }
    let image: Value = row_values_to_object(schema, values);
    nodedb_types::value_to_msgpack(&image).map_err(|e| crate::Error::Serialization {
        format: "msgpack".into(),
        detail: format!("columnar resolve image of '{collection}': {e}"),
    })
}

/// The staged row body as a column-name object, MessagePack-encoded. A
/// `system_from` stamp replaces the row's `_ts_system`.
pub(super) fn staged_image(
    collection: &str,
    schema: Option<&ColumnarSchema>,
    surrogate: u32,
    body: &[u8],
    system_from: Option<i64>,
) -> crate::Result<Vec<u8>> {
    let (schema, mut values) = decode_staged_values(collection, schema, surrogate, body)?;
    values_to_image_msgpack(collection, schema, &mut values, system_from)
}

/// Emit one unbounded `columnar_image` record for all rows of the collection.
pub(super) fn emit_whole_collection(
    params: &ColumnarCollectionImages<'_>,
    truncated: bool,
    ops: &mut dyn OpSink,
) -> crate::Result<()> {
    let collection = params.coll_key.2.as_str();
    let mut writer = ColumnarChunkWriter::new(collection, params.schema_bytes, None)?;
    for item in params.overlay.iter_for_collection(params.coll_key) {
        let (slot, staged) = item?;
        let wal_surrogate = params.overlay.wal_surrogate(params.coll_key, slot)?;
        let prior_pk_msgpack = if truncated {
            Vec::new()
        } else {
            params
                .overlay
                .base_pk(params.coll_key, slot)?
                .unwrap_or_default()
        };
        let system_from = params.stamps.and_then(|s| s.get(&slot).copied());
        let image_msgpack = match &*staged {
            Staged::Put(body) => staged_image(collection, params.schema, slot, body, system_from)?,
            Staged::Tombstone if prior_pk_msgpack.is_empty() => continue,
            Staged::Tombstone => Vec::new(),
        };
        writer.push(
            ColumnarImageWalRow {
                surrogate: wal_surrogate,
                prior_pk_msgpack,
                image_msgpack,
                system_from,
            },
            ops,
        )?;
    }
    writer.flush(ops)
}

/// Emit displaced `prior_pk` removal chunks in ascending surrogate order, and
/// return whether any `Staged::Put` row was seen.
pub(super) fn emit_bounded_removals(
    params: &ColumnarCollectionImages<'_>,
    bitemporal: bool,
    max_bytes: usize,
    ops: &mut dyn OpSink,
) -> crate::Result<bool> {
    let collection = params.coll_key.2.as_str();
    let mut has_puts = false;
    let mut removals = ColumnarChunkWriter::new(collection, &[], Some(max_bytes))?;
    for item in params.overlay.iter_for_collection(params.coll_key) {
        let (slot, staged) = item?;
        if matches!(&*staged, Staged::Put(_)) {
            has_puts = true;
        }
        let Some(prior_pk_msgpack) = params.overlay.base_pk(params.coll_key, slot)? else {
            continue;
        };
        if prior_pk_msgpack.is_empty() {
            continue;
        }
        if bitemporal && let Staged::Put(body) = &*staged {
            let (schema_ref, values) = decode_staged_values(collection, params.schema, slot, body)?;
            if pks_equal(collection, schema_ref, slot, &prior_pk_msgpack, &values)? {
                continue;
            }
        }
        let wal_surrogate = params.overlay.wal_surrogate(params.coll_key, slot)?;
        let system_from = params.stamps.and_then(|s| s.get(&slot).copied());
        removals.push(
            ColumnarImageWalRow {
                surrogate: wal_surrogate,
                prior_pk_msgpack,
                image_msgpack: Vec::new(),
                system_from,
            },
            ops,
        )?;
    }
    removals.flush(ops)?;
    Ok(has_puts)
}

/// Emit `Staged::Put` post-image chunks in ascending slot order.
pub(super) fn emit_bounded_inserts(
    params: &ColumnarCollectionImages<'_>,
    check_same_bitemporal_pk: bool,
    max_bytes: usize,
    ops: &mut dyn OpSink,
) -> crate::Result<()> {
    let collection = params.coll_key.2.as_str();
    let mut inserts = ColumnarChunkWriter::new(collection, params.schema_bytes, Some(max_bytes))?;
    for item in params.overlay.iter_for_collection(params.coll_key) {
        let (slot, staged) = item?;
        let Staged::Put(body) = &*staged else {
            continue;
        };
        let wal_surrogate = params.overlay.wal_surrogate(params.coll_key, slot)?;
        let system_from = params.stamps.and_then(|s| s.get(&slot).copied());
        let (prior_pk_msgpack, image_msgpack) = if check_same_bitemporal_pk
            && let Some(prior) = params.overlay.base_pk(params.coll_key, slot)?
            && !prior.is_empty()
        {
            let (schema_ref, mut values) =
                decode_staged_values(collection, params.schema, slot, body)?;
            let keep_prior = pks_equal(collection, schema_ref, slot, &prior, &values)?;
            let image = values_to_image_msgpack(collection, schema_ref, &mut values, system_from)?;
            (if keep_prior { prior } else { Vec::new() }, image)
        } else {
            (
                Vec::new(),
                staged_image(collection, params.schema, slot, body, system_from)?,
            )
        };
        inserts.push(
            ColumnarImageWalRow {
                surrogate: wal_surrogate,
                prior_pk_msgpack,
                image_msgpack,
                system_from,
            },
            ops,
        )?;
    }
    inserts.flush(ops)
}
