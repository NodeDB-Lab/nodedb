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

use crate::control::security::redaction::RedactionStore;
use crate::control::sequence::{SequenceAccess, SessionSequenceAccess};
use crate::control::server::exchange::read_scope::ReadScope;
use crate::control::server::response_shape::schema::CpComputedColumn;
use crate::control::server::response_shape::stamp::stamp_rows;
use crate::control::server::response_shape::types::ShapedRow;
use crate::control::state::SharedState;
use crate::types::TenantId;
use nodedb_types::Value;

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
    /// `sources` are the branch's mask sources, as `(qualifier, collection)`.
    /// With `positions`, each row then holds only the set operation's output
    /// columns, under the output keys.
    pub(super) fn stamp(
        &self,
        rows: Vec<u8>,
        computed_bytes: &[u8],
        sources: &[(String, String)],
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
    fn masks(&self, sources: &[(String, String)]) -> bool {
        !self.roles.is_empty()
            && sources.iter().any(|(_, collection)| {
                self.store.has_any_rule_for_collection(
                    self.tenant_id.as_u64(),
                    collection,
                    self.roles,
                )
            })
    }

    /// Mask the stored cells of every row by the rules of `sources`.
    fn mask(&self, rows: &mut [ShapedRow], sources: &[(String, String)]) {
        for row in rows.iter_mut() {
            self.store
                .apply_flat_row_typed(self.tenant_id.as_u64(), self.roles, sources, row);
        }
    }

    /// Mask `rows`, then stamp `columns` onto them: the plain SELECT order.
    fn evaluate(
        &self,
        rows: &mut [ShapedRow],
        columns: &[CpComputedColumn],
        sources: &[(String, String)],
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
mod tests {
    use std::sync::Arc;

    use nodedb_types::DatabaseId;

    use super::*;
    use crate::bridge::expr_eval::SqlExpr;
    use crate::control::security::catalog::sequence_types::StoredSequence;
    use crate::control::security::redaction::{RedactionMode, RedactionPolicy, RedactionRule};
    use crate::control::sequence::{SequenceRegistry, SessionSequenceValues};

    const TENANT: TenantId = TenantId::new(1);
    const DB: DatabaseId = DatabaseId::DEFAULT;

    fn store_masking_email() -> RedactionStore {
        let store = RedactionStore::new();
        store.create_policy(RedactionPolicy {
            name: "users_support_email".to_string(),
            tenant_id: TENANT.as_u64(),
            collection: "users".to_string(),
            display_collection: "users".to_string(),
            for_role: "support".to_string(),
            rules: vec![RedactionRule {
                field: "email".to_string(),
                mode: RedactionMode::Mask("***".to_string()),
            }],
        });
        store
    }

    fn registry_with_s() -> SequenceRegistry {
        let registry = SequenceRegistry::new();
        registry
            .create(StoredSequence::new(
                DB.as_u64(),
                TENANT.as_u64(),
                "s".to_string(),
                "alice".to_string(),
            ))
            .expect("create sequence");
        registry
    }

    fn accessor(name: &str) -> SqlExpr {
        SqlExpr::Function {
            name: name.to_string(),
            args: vec![SqlExpr::Literal(Value::String("s".to_string()))],
        }
    }

    fn column(alias: &str, expr: SqlExpr) -> CpComputedColumn {
        CpComputedColumn {
            alias: alias.to_string(),
            expr,
        }
    }

    fn user_row() -> ShapedRow {
        let mut row = ShapedRow::new();
        row.insert("email".to_string(), Value::String("a@x.com".to_string()));
        row
    }

    fn masking<'a>(store: &'a RedactionStore, roles: &'a [String]) -> BranchMasking<'a> {
        BranchMasking {
            store,
            tenant_id: TENANT,
            roles,
        }
    }

    fn users() -> Vec<(String, String)> {
        vec![(String::new(), "users".to_string())]
    }

    fn evaluate(
        masking: &BranchMasking<'_>,
        rows: &mut [ShapedRow],
        columns: &[CpComputedColumn],
        access: &dyn SequenceAccess,
    ) -> crate::Result<()> {
        masking.evaluate(
            rows,
            columns,
            &users(),
            access,
            &nodedb_crs::CrsContext::builtin_only(),
        )
    }

    /// A computed column reads the masked value, and the stored cell is
    /// masked too, as in a plain SELECT.
    #[test]
    fn a_computed_column_reads_the_masked_value() {
        let store = store_masking_email();
        let registry = registry_with_s();
        let access = SessionSequenceAccess::new(&registry, None, DB, TENANT);
        let roles = vec!["support".to_string()];
        let mut rows = vec![user_row()];
        evaluate(
            &masking(&store, &roles),
            &mut rows,
            &[column("e", SqlExpr::Column("email".to_string()))],
            &access,
        )
        .expect("evaluate");
        assert_eq!(rows[0]["e"], Value::String("***".to_string()));
        assert_eq!(rows[0]["email"], Value::String("***".to_string()));
    }

    /// A computed alias named like a redacted stored field is written after
    /// the mask, so it keeps its computed value, as in a plain SELECT.
    #[test]
    fn a_computed_alias_named_like_a_redacted_field_is_not_masked() {
        let store = store_masking_email();
        let registry = registry_with_s();
        let access = SessionSequenceAccess::new(&registry, None, DB, TENANT);
        let roles = vec!["support".to_string()];
        let mut rows = vec![user_row()];
        evaluate(
            &masking(&store, &roles),
            &mut rows,
            &[column("email", accessor("nextval"))],
            &access,
        )
        .expect("evaluate");
        assert_eq!(rows[0]["email"], Value::Integer(1));
    }

    /// A role no policy names reads the stored value.
    #[test]
    fn a_role_without_a_rule_reads_the_stored_value() {
        let store = store_masking_email();
        let registry = registry_with_s();
        let access = SessionSequenceAccess::new(&registry, None, DB, TENANT);
        let roles = vec!["analyst".to_string()];
        let mut rows = vec![user_row()];
        evaluate(
            &masking(&store, &roles),
            &mut rows,
            &[column("e", SqlExpr::Column("email".to_string()))],
            &access,
        )
        .expect("evaluate");
        assert_eq!(rows[0]["e"], Value::String("a@x.com".to_string()));
        assert_eq!(rows[0]["email"], Value::String("a@x.com".to_string()));
    }

    /// A read for no user masks nothing, as every read for no user.
    #[test]
    fn no_roles_mask_nothing() {
        let store = store_masking_email();
        let registry = registry_with_s();
        let access = SessionSequenceAccess::new(&registry, None, DB, TENANT);
        let mut rows = vec![user_row()];
        evaluate(
            &masking(&store, &[]),
            &mut rows,
            &[column("e", SqlExpr::Column("email".to_string()))],
            &access,
        )
        .expect("evaluate");
        assert_eq!(rows[0]["e"], Value::String("a@x.com".to_string()));
    }

    /// A branch's `nextval` records into the session map, so a later branch
    /// and a later statement read it through `currval`.
    #[test]
    fn nextval_in_one_branch_is_currval_in_the_next_and_in_the_session() {
        let store = RedactionStore::new();
        let registry = registry_with_s();
        let session = Arc::new(SessionSequenceValues::new());
        let access = SessionSequenceAccess::new(&registry, Some(Arc::clone(&session)), DB, TENANT);

        let mut first = vec![user_row()];
        evaluate(
            &masking(&store, &[]),
            &mut first,
            &[column("v", accessor("nextval"))],
            &access,
        )
        .expect("nextval branch");
        let mut second = vec![user_row()];
        evaluate(
            &masking(&store, &[]),
            &mut second,
            &[column("v", accessor("currval"))],
            &access,
        )
        .expect("currval branch");

        assert_eq!(first[0]["v"], second[0]["v"]);
        let Value::Integer(drawn) = &first[0]["v"] else {
            panic!("nextval must stamp an integer");
        };
        assert_eq!(
            session.last(DB.as_u64(), TENANT.as_u64(), "s"),
            Some(*drawn)
        );
    }

    /// `currval` before any `nextval` in the session keeps its own class.
    #[test]
    fn currval_before_nextval_is_prerequisite_state() {
        let store = RedactionStore::new();
        let registry = registry_with_s();
        let access = SessionSequenceAccess::new(
            &registry,
            Some(Arc::new(SessionSequenceValues::new())),
            DB,
            TENANT,
        );
        let mut rows = vec![user_row()];
        let err = evaluate(
            &masking(&store, &[]),
            &mut rows,
            &[column("v", accessor("currval"))],
            &access,
        )
        .expect_err("must fail");
        assert!(matches!(
            err,
            crate::Error::ObjectNotInPrerequisiteState { .. }
        ));
    }

    /// A later branch's cells take the output keys by position, and the
    /// row keeps no other column.
    #[test]
    fn a_branch_row_takes_the_output_keys_by_position() {
        let mut row = ShapedRow::new();
        row.insert("id".to_string(), Value::Integer(1));
        row.insert("name".to_string(), Value::String("ali".to_string()));
        row.insert("currval('s')".to_string(), Value::Integer(7));
        let branch = vec!["currval('s')".to_string(), "t.name".to_string()];
        let output = vec!["v".to_string(), "label".to_string()];
        let projected = Positions {
            branch: &branch,
            output: &output,
        }
        .project(&row);
        assert_eq!(projected.len(), 2);
        assert_eq!(projected["v"], Value::Integer(7));
        assert_eq!(projected["label"], Value::String("ali".to_string()));
    }

    /// A position the row does not hold projects as `NULL`.
    #[test]
    fn a_missing_cell_projects_as_null() {
        let branch = vec!["absent".to_string()];
        let output = vec!["v".to_string()];
        let projected = Positions {
            branch: &branch,
            output: &output,
        }
        .project(&ShapedRow::new());
        assert_eq!(projected["v"], Value::Null);
    }
}
