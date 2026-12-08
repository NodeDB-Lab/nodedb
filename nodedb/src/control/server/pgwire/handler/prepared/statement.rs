// SPDX-License-Identifier: BUSL-1.1

//! ParsedStatement — the result of parsing SQL in the extended query protocol.
//!
//! Stored in pgwire's `StoredStatement<ParsedStatement>` after a Parse message.
//! Contains the original SQL text, catalog stamps, and pre-inferred
//! parameter/result schemas, plus Describe state so DDL changes after Parse
//! never serve stale RowDescriptions or silently drop open-schema fields.

use std::sync::{Arc, Mutex, Weak};

use pgwire::api::Type;
use pgwire::api::portal::{Format, Portal, PortalExecutionState};
use pgwire::api::results::FieldInfo;

use crate::control::server::pgwire::types::wire_type::result_fields;
use crate::control::server::response_shape::schema::{OutputColumn, OutputSchema};
use crate::control::server::response_shape::types::DdlColType;

/// One result column of a parsed statement: its output name, the key the
/// executor emits its value under, and its type.
///
/// The key differs from the name for a join column (`d.n` announced as `n`)
/// and for an aliased column reference (`n AS x` emitted under `n`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResultColumn {
    pub name: String,
    pub lookup_key: String,
    pub ty: DdlColType,
}

impl From<&OutputColumn> for ResultColumn {
    fn from(column: &OutputColumn) -> Self {
        Self {
            name: column.display_name.clone(),
            lookup_key: column.lookup_key.clone(),
            ty: column.ty,
        }
    }
}

/// Active collection identity and revision stamp observed at planning time.
///
/// Tracks `incarnation` in addition to `descriptor_version` because
/// `DROP COLLECTION ... PURGE; CREATE COLLECTION ...` resets
/// `descriptor_version` back to `1` while assigning a fresh `incarnation`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CollectionStamp {
    pub name: String,
    pub incarnation: nodedb_types::Hlc,
    pub descriptor_version: u64,
}

/// Catalog-derived result signature captured when a statement or portal is
/// analyzed, used to detect DDL changes that alter a previously committed
/// `RowDescription` (SQLSTATE `0A000`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResultSignature {
    pub columns: Vec<ResultColumn>,
    pub is_star: bool,
    pub expanded: bool,
    pub declared_key: Option<String>,
    pub collection_stamps: Vec<CollectionStamp>,
}

/// Concrete schema committed on the wire by `Describe('S')` or `Describe('P')`.
#[derive(Debug, Clone)]
pub struct DescribedOutput {
    pub signature: ResultSignature,
    pub param_types: Vec<Option<Type>>,
    pub result_columns: Vec<ResultColumn>,
    /// True when an open-schema `*` was concretely resolved at Describe time,
    /// so Execute must project onto `result_columns` with `is_star = false`.
    pub fixed_star: bool,
    /// Per-column wire formats (`0` text / `1` binary) already committed inside a
    /// pre-started portal `QueryResponse`, so `Describe('P')` matches its bytes.
    pub portal_formats: Option<Vec<i16>>,
}

/// Tracks committed `Describe` metadata across the lifetime of a `ParsedStatement`.
#[derive(Debug, Default)]
pub struct DescribeState {
    pub statement: Option<DescribedOutput>,
    pub portals: Vec<(
        Weak<tokio::sync::Mutex<PortalExecutionState>>,
        DescribedOutput,
    )>,
}

/// A parsed SQL statement for the extended query protocol.
///
/// Created by `NodeDbQueryParser::parse_sql` during a Parse message.
/// The pgwire crate stores this as `StoredStatement<ParsedStatement>`.
/// On Describe / Bind / Execute, live catalog metadata is re-resolved when
/// needed so DDL changes after Parse are respected.
#[derive(Debug, Clone)]
pub struct ParsedStatement {
    /// Original SQL text (may contain `$1`, `$2` placeholders).
    pub sql: String,
    /// Parameter type OIDs explicitly declared by the client in `Parse`.
    pub client_param_types: Vec<Option<Type>>,
    /// Resolved parameter types, indexed by position: `param_types[0]` is
    /// the type of `$1`. A slot holds the type the client declared in its
    /// Parse message when it declared one, otherwise the type inferred from
    /// the SQL text by `nodedb_sql::infer_placeholder_types`.
    pub param_types: Vec<Option<Type>>,
    /// Result columns inferred from the logical plan at Parse time.
    /// Empty for DML statements (INSERT/UPDATE/DELETE) without `RETURNING`.
    pub result_columns: Vec<ResultColumn>,
    /// Full planner `OutputSchema` preserved across Parse/Describe/Execute.
    pub output_schema: OutputSchema,
    /// True when the SQL is a DSL statement (SEARCH, GRAPH, MATCH, UPSERT INTO,
    /// etc.) that `plan_sql` cannot parse.
    pub is_dsl: bool,
    /// Active collection stamps recorded at Parse time.
    pub collection_stamps: Vec<CollectionStamp>,
    /// Committed Describe('S') and per-portal Describe('P') output contracts.
    pub describe_state: Arc<Mutex<DescribeState>>,
}

impl ParsedStatement {
    /// Construct a minimal `ParsedStatement` for control or bypass paths.
    pub(crate) fn simple(
        sql: String,
        client_param_types: Vec<Option<Type>>,
        param_types: Vec<Option<Type>>,
        result_columns: Vec<ResultColumn>,
        is_dsl: bool,
    ) -> Self {
        let columns: Vec<OutputColumn> = result_columns
            .iter()
            .map(|c| OutputColumn {
                display_name: c.name.clone(),
                lookup_key: c.lookup_key.clone(),
                ty: c.ty,
            })
            .collect();
        Self {
            sql,
            client_param_types,
            param_types,
            result_columns,
            output_schema: OutputSchema {
                columns,
                is_star: false,
                star: Default::default(),
                cp_computed: Vec::new(),
                declared_key: None,
            },
            is_dsl,
            collection_stamps: Vec::new(),
            describe_state: Arc::new(Mutex::new(DescribeState::default())),
        }
    }

    /// Build `FieldInfo` descriptors from `columns` under `requested` formats.
    pub(super) fn fields_for_columns(
        columns: &[ResultColumn],
        requested: &Format,
    ) -> Vec<FieldInfo> {
        result_fields(
            columns
                .iter()
                .map(|column| (column.name.as_str(), column.ty)),
            requested,
        )
    }

    /// The RowDescription of the result columns under the client's
    /// `requested` result formats. A statement Describe passes text, because
    /// the formats are not known before Bind.
    pub fn result_fields(&self, requested: &Format) -> Vec<FieldInfo> {
        Self::fields_for_columns(&self.result_columns, requested)
    }

    /// Return the committed `Describe('S')` output if `Describe('S')` already ran.
    pub(super) fn statement_describe(&self) -> Option<DescribedOutput> {
        self.describe_state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .statement
            .clone()
    }

    /// Record the committed `Describe('S')` output once.
    pub(super) fn record_statement_describe(&self, described: DescribedOutput) {
        let mut guard = self
            .describe_state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if guard.statement.is_none() {
            guard.statement = Some(described);
        }
    }

    /// Return the committed `Describe('P')` output for `portal`, if any.
    pub(super) fn portal_describe(&self, portal: &Portal<Self>) -> Option<DescribedOutput> {
        let target = Arc::downgrade(&portal.state);
        let mut guard = self
            .describe_state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        guard.portals.retain(|(weak, _)| weak.strong_count() > 0);
        guard
            .portals
            .iter()
            .find(|(weak, _)| Weak::ptr_eq(weak, &target))
            .map(|(_, desc)| desc.clone())
    }

    /// Record the committed `Describe('P')` output for `portal`.
    pub(super) fn record_portal_describe(&self, portal: &Portal<Self>, described: DescribedOutput) {
        let target = Arc::downgrade(&portal.state);
        let mut guard = self
            .describe_state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        guard.portals.retain(|(weak, _)| weak.strong_count() > 0);
        if let Some((_, existing)) = guard
            .portals
            .iter_mut()
            .find(|(weak, _)| Weak::ptr_eq(weak, &target))
        {
            *existing = described;
        } else {
            guard.portals.push((target, described));
        }
    }
}

/// Build concrete `OutputSchema` from described columns (`is_star: false` when non-empty).
pub(super) fn concrete_projection(
    columns: &[ResultColumn],
    live_schema: &OutputSchema,
) -> Option<OutputSchema> {
    if columns.is_empty() {
        return None;
    }
    let positional_non_star = !live_schema.is_star && columns.len() == live_schema.columns.len();
    let single_span = (live_schema.is_star && live_schema.star.spans.len() == 1)
        .then(|| &live_schema.star.spans[0]);
    let prefix_len = single_span.map_or(0, |s| s.columns.start);
    let suffix_start = single_span.map_or(0, |s| s.columns.end);
    let suffix_len = single_span.map_or(0, |_| {
        live_schema.columns.len().saturating_sub(suffix_start)
    });
    let can_map_bounds = single_span.is_some() && columns.len() >= prefix_len + suffix_len;

    Some(OutputSchema {
        columns: columns
            .iter()
            .enumerate()
            .map(|(idx, c)| {
                let bound_key = if positional_non_star {
                    live_schema.columns.get(idx).map(|lc| lc.lookup_key.clone())
                } else if can_map_bounds {
                    if idx < prefix_len {
                        live_schema.columns.get(idx).map(|lc| lc.lookup_key.clone())
                    } else if idx >= columns.len() - suffix_len {
                        live_schema
                            .columns
                            .get(suffix_start + (idx - (columns.len() - suffix_len)))
                            .map(|lc| lc.lookup_key.clone())
                    } else {
                        None
                    }
                } else {
                    None
                };
                OutputColumn {
                    display_name: c.name.clone(),
                    lookup_key: bound_key.unwrap_or_else(|| c.lookup_key.clone()),
                    ty: c.ty,
                }
            })
            .collect(),
        is_star: false,
        star: Default::default(),
        cp_computed: live_schema.cp_computed.clone(),
        declared_key: live_schema.declared_key.clone(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn concrete_projection_rebinds_non_star_lookup_keys_positionally() {
        let committed = vec![
            ResultColumn {
                name: "pg_encoding_to_char(NULL)".to_owned(),
                lookup_key: "pg_encoding_to_char(NULL)".to_owned(),
                ty: DdlColType::Text,
            },
            ResultColumn {
                name: "cast(null as bigint) + 1".to_owned(),
                lookup_key: "cast(null as bigint) + 1".to_owned(),
                ty: DdlColType::Int8,
            },
        ];
        let live_schema = OutputSchema {
            columns: vec![
                OutputColumn {
                    display_name: "pg_encoding_to_char(6)".to_owned(),
                    lookup_key: "pg_encoding_to_char(6)".to_owned(),
                    ty: DdlColType::Text,
                },
                OutputColumn {
                    display_name: "cast(2147483647 as bigint) + 1".to_owned(),
                    lookup_key: "cast(2147483647 as bigint) + 1".to_owned(),
                    ty: DdlColType::Int8,
                },
            ],
            is_star: false,
            star: Default::default(),
            cp_computed: Vec::new(),
            declared_key: None,
        };

        let projected = concrete_projection(&committed, &live_schema).expect("non-empty columns");
        assert!(!projected.is_star);
        assert_eq!(
            projected.columns[0].display_name,
            "pg_encoding_to_char(NULL)"
        );
        assert_eq!(projected.columns[0].lookup_key, "pg_encoding_to_char(6)");
        assert_eq!(
            projected.columns[1].display_name,
            "cast(null as bigint) + 1"
        );
        assert_eq!(
            projected.columns[1].lookup_key,
            "cast(2147483647 as bigint) + 1"
        );
        assert_eq!(projected.columns[1].ty, DdlColType::Int8);
    }
}
