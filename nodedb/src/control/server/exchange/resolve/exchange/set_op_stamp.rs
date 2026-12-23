// SPDX-License-Identifier: BUSL-1.1

//! Column redaction and Control-Plane computed columns of one set-operation
//! branch.
//!
//! A branch evaluates its computed columns before the merge, so a `UNION`
//! compares each branch's own values. A branch row follows the plain SELECT
//! order: column redaction masks its stored cells, then the computed
//! columns read the masked values and write their aliases. A computed alias
//! is written after the mask, so it is never masked, as in a plain SELECT.
//! The response shaper masks no cell of a set operation's rows again: its
//! mask sources skip set operations (`mask_source_collections`).
//!
//! Sequence accessors resolve against the requester's session `currval`
//! map, the same map the response shaper reads for a plain SELECT.

use crate::bridge::envelope::PhysicalPlan;
use crate::control::planner::redaction_refusal::renamed_columns;
use crate::control::security::redaction::RedactionStore;
use crate::control::sequence::{SequenceAccess, SessionSequenceAccess};
use crate::control::server::exchange::read_scope::ReadScope;
use crate::control::server::response_shape::redaction::mask_source_collections;
use crate::control::server::response_shape::schema::CpComputedColumn;
use crate::control::server::response_shape::stamp::stamp_rows;
use crate::control::server::response_shape::types::ShapedRow;
use crate::control::state::SharedState;
use crate::types::TenantId;
use nodedb_physical::physical_plan::RenamedColumn;
use nodedb_types::{DatabaseId, Value};

/// What the requester's redaction rules match on one branch's rows.
#[derive(Default)]
pub(super) struct BranchSources {
    /// The branch's mask sources, as `(qualifier, collection)`.
    collections: Vec<(String, String)>,
    /// The stored columns the branch emits under another name.
    renames: Vec<RenamedColumn>,
}

impl BranchSources {
    /// The sources of the branch that reads `input`.
    pub(super) fn of(input: &PhysicalPlan, database_id: DatabaseId) -> crate::Result<Self> {
        Ok(Self {
            collections: mask_source_collections(input, database_id),
            renames: renamed_columns(input, database_id)?,
        })
    }
}

/// Masks and evaluates every branch of one set operation.
pub(super) struct BranchStamper<'a> {
    sequences: SessionSequenceAccess<'a>,
    crs: nodedb_crs::CrsContext<'static>,
    masking: BranchMasking<'a>,
}

impl<'a> BranchStamper<'a> {
    /// A stamper for a set operation read under `scope`.
    pub(super) fn new(state: &'a SharedState, scope: ReadScope<'a>) -> Self {
        let requester = scope.requester;
        Self {
            sequences: SessionSequenceAccess::for_session(
                state,
                requester.and_then(|requester| requester.sequences.clone()),
                scope.database_id,
                scope.tenant_id,
            ),
            crs: crate::control::crs_context::crs_context_for(state),
            masking: BranchMasking {
                store: &state.redaction,
                tenant_id: scope.tenant_id,
                roles: requester.map_or(&[][..], |requester| requester.roles.as_slice()),
            },
        }
    }

    /// `rows`, one branch's msgpack row array, masked by the rules of
    /// `sources` and then stamped with each of `computed_bytes`' columns
    /// under its alias. A column reads the columns stamped before it.
    /// With `positions`, each row then holds only the set operation's output
    /// columns, under the output keys.
    pub(super) fn stamp(
        &self,
        rows: Vec<u8>,
        computed_bytes: &[u8],
        sources: &BranchSources,
        positions: Option<Positions<'_>>,
    ) -> crate::Result<Vec<u8>> {
        let masks = self.masking.masks(sources);
        if computed_bytes.is_empty() && !masks && positions.is_none() {
            return Ok(rows);
        }
        let columns = if computed_bytes.is_empty() {
            Vec::new()
        } else {
            decode_columns(computed_bytes)?
        };
        let mut shaped = decode_rows(&rows)?;
        self.masking
            .evaluate(&mut shaped, &columns, sources, &self.sequences, &self.crs)?;
        if let Some(positions) = positions {
            shaped = shaped.iter().map(|row| positions.project(row)).collect();
        }
        encode_rows(shaped)
    }
}

/// The positional columns of one branch and of the set operation.
///
/// A set operation announces its first branch's columns. A branch's value at
/// position `i` is the set operation's value at position `i`, whatever the
/// branch names it.
#[derive(Clone, Copy)]
pub(super) struct Positions<'p> {
    /// The branch's row key at each position.
    pub(super) branch: &'p [String],
    /// The set operation's output row key at each position.
    pub(super) output: &'p [String],
}

impl Positions<'_> {
    /// `row` with only the output columns: each branch cell under its
    /// position's output key. A cell the row lacks is `NULL`.
    fn project(&self, row: &ShapedRow) -> ShapedRow {
        let mut out = ShapedRow::new();
        for (branch_key, output_key) in self.branch.iter().zip(self.output) {
            let value = lookup(row, branch_key).cloned().unwrap_or(Value::Null);
            out.insert(output_key.clone(), value);
        }
        out
    }
}

/// The cell of `row` under `key`, or under its column part when `key` is
/// qualified (`alias.col`), as the response shaper looks a column up.
fn lookup<'r>(row: &'r ShapedRow, key: &str) -> Option<&'r Value> {
    row.get(key)
        .or_else(|| key.rsplit_once('.').and_then(|(_, column)| row.get(column)))
}

/// The requester's column redaction over branch rows.
struct BranchMasking<'a> {
    store: &'a RedactionStore,
    tenant_id: TenantId,
    /// The requester's roles. Empty when the read runs for no user, which
    /// masks nothing, as a plain read for no user masks nothing.
    roles: &'a [String],
}

impl BranchMasking<'_> {
    /// Whether a rule for the requester's roles covers one of `sources`.
    fn masks(&self, sources: &BranchSources) -> bool {
        !self.roles.is_empty()
            && sources.collections.iter().any(|(_, collection)| {
                self.store.has_any_rule_for_collection(
                    self.tenant_id.as_u64(),
                    collection,
                    self.roles,
                )
            })
    }

    /// Mask the stored cells of every row by the rules of `sources`.
    fn mask(&self, rows: &mut [ShapedRow], sources: &BranchSources) {
        for row in rows.iter_mut() {
            let tenant_id = self.tenant_id.as_u64();
            self.store
                .apply_renamed_typed(tenant_id, self.roles, &sources.renames, row);
            self.store
                .apply_flat_row_typed(tenant_id, self.roles, &sources.collections, row);
        }
    }

    /// Mask `rows`, then stamp `columns` onto them: the plain SELECT order.
    fn evaluate(
        &self,
        rows: &mut [ShapedRow],
        columns: &[CpComputedColumn],
        sources: &BranchSources,
        sequences: &dyn SequenceAccess,
        crs: &nodedb_crs::CrsContext<'_>,
    ) -> crate::Result<()> {
        if self.masks(sources) {
            self.mask(rows, sources);
        }
        stamp_rows(rows, columns, sequences, crs)
    }
}

/// The msgpack-encoded computed columns of one branch.
fn decode_columns(bytes: &[u8]) -> crate::Result<Vec<CpComputedColumn>> {
    let columns: Vec<crate::bridge::expr_eval::ComputedColumn> = zerompk::from_msgpack(bytes)
        .map_err(|e| crate::Error::Internal {
            detail: format!("malformed set-operation computed columns: {e}"),
        })?;
    Ok(columns
        .into_iter()
        .map(|column| CpComputedColumn {
            alias: column.alias,
            expr: column.expr,
        })
        .collect())
}

/// One branch's msgpack row array as flat rows.
fn decode_rows(rows: &[u8]) -> crate::Result<Vec<ShapedRow>> {
    let mut shaped = Vec::new();
    for row in crate::control::server::payload_merge::payload_rows(rows)? {
        let value =
            nodedb_types::object_msgpack::decode_object(&row).map_err(|e| crate::Error::Codec {
                detail: format!("set-operation branch row: {e}"),
            })?;
        let nodedb_types::Value::Object(fields) = value else {
            return Err(crate::Error::Codec {
                detail: "set-operation branch row is not an object".into(),
            });
        };
        shaped.push(fields.into_iter().collect::<ShapedRow>());
    }
    Ok(shaped)
}

/// Flat rows as one msgpack row array.
fn encode_rows(rows: Vec<ShapedRow>) -> crate::Result<Vec<u8>> {
    let encoded = rows
        .into_iter()
        .map(|row| {
            zerompk::to_msgpack_vec(&nodedb_types::Value::Object(row.into_iter().collect()))
                .map_err(|e| crate::Error::Serialization {
                    format: "msgpack".into(),
                    detail: format!("set-operation branch row: {e}"),
                })
        })
        .collect::<crate::Result<Vec<_>>>()?;
    Ok(crate::data::executor::response_codec::encode_binary_rows(
        &encoded,
    ))
}

#[cfg(test)]
#[path = "set_op_stamp_tests.rs"]
mod tests;
