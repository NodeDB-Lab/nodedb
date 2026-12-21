// SPDX-License-Identifier: BUSL-1.1

//! The frozen `RETURNING` answer of one write the write gate routed through
//! Calvin.
//!
//! The routed write carries its `RETURNING` contract, so its participant
//! evaluates the list before it votes and answers the frozen rows. The
//! write's caller shapes the answer as it shapes a direct write's. The
//! answer travels framed as a MessagePack extension of its own type, which
//! no row payload starts with, so the shaper answers its rows as they are
//! and draws no sequence value.

use super::calvin_contract::contract_rows;
use super::calvin_fold::{CalvinBatchFold, CalvinFoldCtx};
use super::project::cell_keys;
use super::schema::OutputSchema;
use super::types::{ShapedRow, ShapedRows};
use crate::control::sequence::{SequenceAccess, SequenceRecorder};
use nodedb_physical::physical_plan::PhysicalPlan;

/// The MessagePack `ext 32` marker.
const EXT32: u8 = 0xc9;
/// The extension type of a framed frozen answer.
const FROZEN_ANSWER_TYPE: u8 = 0x46;
/// The marker, the four length bytes, and the type byte.
const HEADER: usize = 6;

/// `reply`, an encoded `CalvinFrozenReply`, framed as a frozen answer.
pub fn frame(reply: &[u8]) -> crate::Result<Vec<u8>> {
    let length = u32::try_from(reply.len()).map_err(|_| crate::Error::Internal {
        detail: format!(
            "calvin RETURNING: a frozen answer of {} bytes does not fit its frame",
            reply.len()
        ),
    })?;
    let mut framed = Vec::with_capacity(HEADER + reply.len());
    framed.push(EXT32);
    framed.extend_from_slice(&length.to_be_bytes());
    framed.push(FROZEN_ANSWER_TYPE);
    framed.extend_from_slice(reply);
    Ok(framed)
}

/// The encoded `CalvinFrozenReply` `payload` frames, or `None` for any other
/// payload.
pub fn framed_reply(payload: &[u8]) -> Option<&[u8]> {
    let (header, reply) = payload.split_at_checked(HEADER)?;
    let length = u32::from_be_bytes([header[1], header[2], header[3], header[4]]);
    let framed = header[0] == EXT32
        && header[5] == FROZEN_ANSWER_TYPE
        && usize::try_from(length).is_ok_and(|length| length == reply.len());
    framed.then_some(reply)
}

/// The rows of the frozen answer `reply` to `plan`, as one result set. The
/// session `sequences` records into takes the values the evaluation drew.
/// `projection`, the columns the statement announced, names and types the
/// set as it does a direct write's rows. A caller with no plan in scope
/// passes `None`: an answer with no row then names no column.
pub fn shape_frozen_answer(
    plan: Option<&PhysicalPlan>,
    reply: &[u8],
    projection: Option<&OutputSchema>,
    sequences: Option<&dyn SequenceAccess>,
) -> crate::Result<ShapedRows> {
    let session = sequences
        .and_then(|sequences| sequences.recorder())
        .unwrap_or(&NO_SESSION);
    let ctx = CalvinFoldCtx {
        session,
        no_op: false,
    };
    let sets = contract_rows(plan, reply, &ctx)?;
    let shaped = CalvinBatchFold::one_result_set(sets).ok_or_else(|| crate::Error::Internal {
        detail: "calvin RETURNING: a frozen answer holds no result set".into(),
    })?;
    Ok(apply_announced_projection(shaped, projection))
}

/// A recorder for a caller with no session: it records nothing.
struct NoSession;

static NO_SESSION: NoSession = NoSession;

impl SequenceRecorder for NoSession {
    fn record_obtained(&self, _name: &str, _value: i64) {}

    fn obtained(&self, _name: &str) -> Option<i64> {
        None
    }
}

/// `shaped` under the names and types `projection` announced, one column per
/// announced column. A star keeps the payload's column names while applying
/// every declared `DdlColType` that `projection` knows for those columns.
pub(crate) fn apply_announced_projection(
    mut shaped: ShapedRows,
    projection: Option<&OutputSchema>,
) -> ShapedRows {
    let Some(schema) = projection else {
        return shaped;
    };
    if schema.is_star {
        if shaped.rows.is_empty() && !schema.star.spans.is_empty() {
            let cols = if schema.star.expanded {
                super::compose::star::expanded_star_columns(schema, &shaped.rows)
            } else {
                super::compose::star::row_star_columns(
                    schema,
                    &shaped.rows,
                    OutputSchema::identity_column(Some(schema)),
                )
            };
            let mut answered =
                ShapedRows::from_rows(cols.display_names, cols.column_types, Vec::new());
            answered.notice = shaped.notice;
            return answered;
        }
        for (idx, col) in shaped.columns.iter().enumerate() {
            if let Some(declared) = schema
                .columns
                .iter()
                .find(|c| c.lookup_key == *col || c.display_name == *col)
                && idx < shaped.column_types.len()
            {
                shaped.column_types[idx] = declared.ty;
            }
        }
        return shaped;
    }
    if shaped.rows.is_empty() && !schema.columns.is_empty() {
        let columns = schema
            .columns
            .iter()
            .map(|column| column.display_name.clone())
            .collect();
        let types = schema.columns.iter().map(|column| column.ty).collect();
        let mut answered = ShapedRows::from_rows(columns, types, Vec::new());
        answered.notice = shaped.notice;
        return answered;
    }
    if schema.columns.len() != shaped.columns.len() {
        return shaped;
    }
    let old_keys = shaped.cell_keys();
    let columns: Vec<String> = schema
        .columns
        .iter()
        .map(|column| column.display_name.clone())
        .collect();
    let types = schema.columns.iter().map(|column| column.ty).collect();
    let new_keys = cell_keys(&columns);
    let notice = shaped.notice;
    let rows = shaped
        .rows
        .into_iter()
        .map(|mut row| {
            old_keys
                .iter()
                .zip(&new_keys)
                .filter_map(|(old, new)| row.remove(old).map(|cell| (new.clone(), cell)))
                .collect::<ShapedRow>()
        })
        .collect();
    let mut answered = ShapedRows::from_rows(columns, types, rows);
    answered.notice = notice;
    answered
}

#[cfg(test)]
#[path = "frozen_answer_tests.rs"]
mod tests;
