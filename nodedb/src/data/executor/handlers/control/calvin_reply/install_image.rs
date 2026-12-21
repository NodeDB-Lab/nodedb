// SPDX-License-Identifier: BUSL-1.1

//! The stored bytes a Calvin install writes for a document or CRDT row,
//! derived when the plan stages.
//!
//! The install hands each row's redo value to `apply_point_put`, which
//! derives the stored body with `build_stored_body`: strict defaults,
//! typeguard defaults, generated columns, `_rowid`, declared-type coercion,
//! the hash-chain identity of a schemaless row, and the strict Binary Tuple.
//! The stage runs the same function on the same value, so the image and the
//! installed row are equal by construction.
//!
//! - A document row's redo value is its staged body, a strict tuple decoded
//!   back to MessagePack as the resolve emits it.
//! - A CRDT row's value is the Loro row its install predicts, encoded as the
//!   install encodes it (`crdt_row_body`).
//!
//! The version stamp of a bitemporal row exists only at the install, and a
//! read never shows it. The hash-chain link (`_chain_hash`, `_chain_seq`)
//! of a `HASH_CHAIN` row follows every row the slice puts, so `chained`
//! derives it once the whole slice staged.

use nodedb_physical::physical_plan::PhysicalPlan;
use nodedb_types::Surrogate;

use super::crdt_writes::{StagedCrdtWrite, predicted_upsert_row};
use super::images::{ReturningImageRow, RowLocation};
use super::target::RowEngine;
use crate::bridge::envelope::ErrorCode;
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::enforcement::typeguard::GuardScope;
use crate::data::executor::handlers::control::convert::crdt_row_body;
use crate::data::executor::handlers::point::apply_put::stored_body::StoredBodyInput;
use crate::data::executor::handlers::transaction::overlay::TouchedSlot;
use crate::data::executor::handlers::transaction::resolve::redo_put_value;
use crate::types::{DatabaseId, TenantId};

/// One row a plan wrote: its overlay slot and its staged body.
pub(super) type WrittenRow<'s> = (&'s TouchedSlot, &'s [u8]);

impl CoreLoop {
    /// The installed image of every row in `written`, which `plan`, a
    /// document or CRDT write, staged. `earlier` holds the CRDT row writes
    /// of the plans staged before `plan`.
    pub(super) fn calvin_installed_rows(
        &self,
        at: &RowLocation<'_>,
        plan: &PhysicalPlan,
        earlier: &[StagedCrdtWrite],
        written: &[WrittenRow<'_>],
    ) -> Result<Vec<ReturningImageRow>, ErrorCode> {
        match at.engine {
            RowEngine::Document => {
                let strict_schema =
                    self.resolve_strict_schema(at.database_id, at.tid, at.collection);
                written
                    .iter()
                    .map(|(slot, body)| {
                        let value = redo_put_value(body, strict_schema.as_ref(), &slot.doc_id)
                            .map_err(ErrorCode::from)?;
                        // A committed redo install stamps every document row
                        // with the stamp its record carries.
                        self.calvin_installed_row(at, slot, &value, true)
                    })
                    .collect()
            }
            RowEngine::Crdt => {
                let this = StagedCrdtWrite::of_plan(plan).ok_or_else(|| ErrorCode::Internal {
                    detail: format!(
                        "calvin RETURNING: the CRDT plan on '{}' writes no row",
                        at.collection
                    ),
                })?;
                let engine = self
                    .crdt_engines
                    .get(&(DatabaseId::new(at.database_id), TenantId::new(at.tid)));
                let row = predicted_upsert_row(engine, earlier, &this)?;
                let value = crdt_row_body(&row).map_err(ErrorCode::from)?;
                let bitemporal = self.is_bitemporal(at.database_id, at.tid, at.collection);
                written
                    .iter()
                    .map(|(slot, _)| self.calvin_installed_row(at, slot, &value, bitemporal))
                    .collect()
            }
            RowEngine::Kv | RowEngine::Vector | RowEngine::Columnar | RowEngine::Timeseries => {
                Err(ErrorCode::Internal {
                    detail: format!(
                        "calvin RETURNING: {:?} rows of '{}' store their staged bytes",
                        at.engine, at.collection
                    ),
                })
            }
        }
    }

    /// The row the install stores for `slot` from the redo value `value`.
    /// `bitemporal` is whether the install stamps the row's version into a
    /// bitemporal strict tuple.
    fn calvin_installed_row(
        &self,
        at: &RowLocation<'_>,
        slot: &TouchedSlot,
        value: &[u8],
        bitemporal: bool,
    ) -> Result<ReturningImageRow, ErrorCode> {
        let surrogate = Surrogate::new(slot.surrogate);
        let config_key = (
            DatabaseId::new(at.database_id),
            TenantId::new(at.tid),
            at.collection.to_string(),
        );
        // A read never shows the version stamp, so the stage's ordinal
        // stands in for the one the install pins. The image is a RETURNING
        // row only. Its decode drops the reserved tuple slots, so the valid
        // interval stays all time here and never reaches storage.
        let body = self
            .build_stored_body(StoredBodyInput {
                config_key: &config_key,
                surrogate,
                value,
                bitemporal,
                sys_from: self.bitemporal_ordinal(),
                valid_from_ms: i64::MIN,
                valid_until_ms: i64::MAX,
                // The install injects defaults again. The stage judged the
                // guards.
                guards: GuardScope::InjectOnly,
            })
            .map_err(ErrorCode::from)?;
        Ok(ReturningImageRow {
            identity: slot.doc_id.clone(),
            surrogate,
            bytes: body.stored,
            vector: None,
        })
    }
}

#[cfg(test)]
#[path = "install_image_tests.rs"]
mod tests;
