// SPDX-License-Identifier: BUSL-1.1

//! Open-schema star expansion and write-plan field extraction for `Describe`.

use std::collections::{HashMap, HashSet};

use nodedb_query::working_field::is_working_field;
use nodedb_sql::types::{KvInsertIntent, MergePlanAction, SqlPlan, VectorPrimaryInsertIntent};
use nodedb_types::Value;
use nodedb_types::columnar::schema::is_reserved_bitemporal_column;
use pgwire::api::Type;
use pgwire::api::results::FieldInfo;

use crate::control::planner::computed_row_key::computed_display_name;
use crate::control::server::response_shape::schema::OutputSchema;
use crate::control::server::response_shape::star_layout::StarReach;
use crate::control::server::response_shape::types::{DdlColType, ShapedRow};

use super::open_star_ast::{build_dml_probe_sqls, collect_plan_collections, quote_ident};
use super::statement::ResultColumn;

/// Probe strategy for resolving open-schema `RETURNING *` fields without
/// mutating storage.
pub(super) enum OpenStarWriteSpec {
    /// Insert / Insert-do-nothing: fields come from the planned inserted rows.
    InsertOnly { rows: Vec<ShapedRow> },
    /// Upsert / Merge: combine planned fields with existing rows from `collection`.
    InsertAndMerge {
        rows: Vec<ShapedRow>,
        collection: String,
        probe_sqls: Vec<String>,
    },
    /// Update / Delete: probe existing rows and union any SET assignment fields.
    ProbeExisting {
        collection: String,
        assignments: Vec<String>,
        probe_sqls: Vec<String>,
    },
}

/// Map a pgwire `Type` back into `DdlColType`.
pub(super) fn pg_type_to_ddl_col_type(ty: &Type) -> DdlColType {
    match *ty {
        Type::INT8 => DdlColType::Int8,
        Type::INT4 => DdlColType::Int4,
        Type::INT2 => DdlColType::Int2,
        Type::FLOAT8 => DdlColType::Float8,
        Type::FLOAT4 => DdlColType::Float4,
        Type::BOOL => DdlColType::Bool,
        Type::BYTEA => DdlColType::Bytea,
        Type::JSON => DdlColType::Json,
        Type::JSONB => DdlColType::Jsonb,
        Type::TIMESTAMP => DdlColType::Timestamp,
        Type::TIMESTAMPTZ => DdlColType::Timestamptz,
        Type::VARCHAR => DdlColType::Varchar,
        Type::FLOAT4_ARRAY => DdlColType::Float4Array,
        Type::FLOAT8_ARRAY => DdlColType::Float8Array,
        Type::NUMERIC => DdlColType::Numeric,
        Type::UUID => DdlColType::Uuid,
        _ => DdlColType::Text,
    }
}

/// Build `ResultColumn`s from `FieldInfo` returned by an executed or probed
/// `QueryResponse`, preserving non-star explicit `lookup_key`s and qualified
/// join `lookup_key`s from `schema`.
pub(super) fn result_columns_from_field_infos(
    fields: &[FieldInfo],
    schema: &OutputSchema,
) -> Vec<ResultColumn> {
    if !schema.is_star || schema.star.spans.len() != 1 {
        return fields
            .iter()
            .map(|field| {
                let matched = schema
                    .columns
                    .iter()
                    .find(|c| c.display_name == field.name());
                let lookup_key = matched
                    .map(|c| c.lookup_key.clone())
                    .unwrap_or_else(|| field.name().to_owned());
                ResultColumn {
                    name: field.name().to_owned(),
                    lookup_key,
                    ty: pg_type_to_ddl_col_type(field.datatype()),
                }
            })
            .collect();
    }

    let span = &schema.star.spans[0];
    let prefix_len = span.columns.start;
    let suffix_len = schema.columns.len().saturating_sub(span.columns.end);
    if fields.len() < prefix_len + suffix_len {
        return fields
            .iter()
            .map(|f| ResultColumn {
                name: f.name().to_owned(),
                lookup_key: f.name().to_owned(),
                ty: pg_type_to_ddl_col_type(f.datatype()),
            })
            .collect();
    }

    let star_end = fields.len() - suffix_len;
    let declared_span = schema.columns.get(span.columns.clone()).unwrap_or(&[]);
    let single_qualifier = match &span.reach {
        StarReach::Sides(qs) if qs.len() == 1 => Some(qs[0].as_str()),
        _ => None,
    };

    let mut out = Vec::with_capacity(fields.len());
    for (idx, field) in fields.iter().enumerate() {
        if idx < prefix_len {
            let col = &schema.columns[idx];
            out.push(ResultColumn {
                name: field.name().to_owned(),
                lookup_key: col.lookup_key.clone(),
                ty: pg_type_to_ddl_col_type(field.datatype()),
            });
        } else if idx >= star_end {
            let col = &schema.columns[span.columns.end + (idx - star_end)];
            out.push(ResultColumn {
                name: field.name().to_owned(),
                lookup_key: col.lookup_key.clone(),
                ty: pg_type_to_ddl_col_type(field.datatype()),
            });
        } else {
            let declared = declared_span
                .iter()
                .find(|c| c.display_name == field.name());
            let lookup_key = if let Some(col) = declared {
                col.lookup_key.clone()
            } else if let Some(q) = single_qualifier {
                format!("{q}.{}", field.name())
            } else {
                field.name().to_owned()
            };
            out.push(ResultColumn {
                name: field.name().to_owned(),
                lookup_key,
                ty: pg_type_to_ddl_col_type(field.datatype()),
            });
        }
    }
    out
}

/// Expand an open-schema `OutputSchema` across `rows` using the exact
/// `derive_columns` + `row_star_columns` order (`identity` first, then keys
/// in first-seen byte order).
pub(super) fn expand_open_star_schema(
    schema: &OutputSchema,
    rows: &[ShapedRow],
) -> Vec<ResultColumn> {
    let identity = OutputSchema::identity_column(Some(schema));
    let derived = derive_columns_identity_first(rows, identity);
    expand_from_ordered_keys(schema, &derived, &HashMap::new())
}

/// Expand an open-schema `OutputSchema` from pre-ordered discovered `(key, ty)` pairs.
pub(super) fn expand_open_star_from_discovered(
    schema: &OutputSchema,
    keys_and_types: &[(String, DdlColType)],
) -> Vec<ResultColumn> {
    let keys: Vec<String> = keys_and_types.iter().map(|(k, _)| k.clone()).collect();
    let types: HashMap<String, DdlColType> = keys_and_types.iter().cloned().collect();
    expand_from_ordered_keys(schema, &keys, &types)
}

fn expand_from_ordered_keys(
    schema: &OutputSchema,
    ordered_keys: &[String],
    discovered_types: &HashMap<String, DdlColType>,
) -> Vec<ResultColumn> {
    let mut out = Vec::with_capacity(schema.columns.len() + ordered_keys.len());
    for position in 0..=schema.columns.len() {
        for span in schema
            .star
            .spans
            .iter()
            .filter(|s| s.columns.start == position)
        {
            let declared_span = schema.columns.get(span.columns.clone()).unwrap_or(&[]);
            for key in ordered_keys {
                if is_hidden_star_key(key) {
                    continue;
                }
                if span.reach.reaches(key) && !schema.star.computed_keys.contains(key) {
                    let ty = declared_span
                        .iter()
                        .find(|c| c.lookup_key == *key)
                        .map(|c| c.ty)
                        .or_else(|| discovered_types.get(key).copied())
                        .unwrap_or(DdlColType::Text);
                    out.push(ResultColumn {
                        name: computed_display_name(span.reach.display_name(key)).into_owned(),
                        lookup_key: key.clone(),
                        ty,
                    });
                }
            }
        }
        let in_star = schema
            .star
            .spans
            .iter()
            .any(|s| s.columns.contains(&position));
        if let Some(col) = schema.columns.get(position).filter(|_| !in_star) {
            out.push(ResultColumn::from(col));
        }
    }
    out
}

fn derive_columns_identity_first(rows: &[ShapedRow], identity: &str) -> Vec<String> {
    let mut cols: Vec<String> = Vec::new();
    let mut seen: HashSet<&str> = HashSet::new();
    if let Some(first) = rows.first() {
        if first.contains_key(identity) {
            cols.push(identity.to_owned());
            seen.insert(identity);
        }
        for key in first.keys() {
            if key != identity && !is_hidden_star_key(key) {
                cols.push(key.clone());
                seen.insert(key.as_str());
            }
        }
    }
    for row in rows.iter().skip(1) {
        for key in row.keys() {
            if !is_hidden_star_key(key) && seen.insert(key.as_str()) {
                cols.push(key.clone());
            }
        }
    }
    cols
}

fn is_hidden_star_key(key: &str) -> bool {
    is_reserved_bitemporal_column(key) || is_working_field(key)
}

/// Classify a write plan with `RETURNING *` into its non-mutating field discovery
/// strategy for `Describe('S')` or `Describe('P')`.
pub(super) fn classify_write_for_open_star(
    sql: &str,
    plans: &[SqlPlan],
    schema: &OutputSchema,
    bound_params: Option<&[nodedb_sql::ParamValue]>,
) -> Option<OpenStarWriteSpec> {
    let mut plan = plans.first()?;
    while let SqlPlan::Cte(cte) = plan {
        plan = &cte.outer;
    }
    let identity = OutputSchema::identity_column(Some(schema));

    match plan {
        SqlPlan::Insert(ins) => Some(OpenStarWriteSpec::InsertOnly {
            rows: sample_rows_from_pairs(identity, &ins.rows),
        }),
        SqlPlan::Upsert(ups) => Some(finish_insert_write(
            sample_rows_from_pairs(identity, &ups.rows),
            &ups.on_conflict_updates,
            true,
            &ups.collection,
        )),
        SqlPlan::KvInsert(kv) => {
            let mut rows = Vec::with_capacity(kv.entries.len().max(1));
            for (_, cols) in &kv.entries {
                let mut row = ShapedRow::new();
                row.insert(identity.to_owned(), Value::Null);
                for (name, _) in cols {
                    row.insert(name.clone(), Value::Null);
                }
                rows.push(row);
            }
            if rows.is_empty() {
                rows.push(ShapedRow::from([(identity.to_owned(), Value::Null)]));
            }
            Some(finish_insert_write(
                rows,
                &kv.on_conflict_updates,
                matches!(kv.intent, KvInsertIntent::Put),
                &kv.collection,
            ))
        }
        SqlPlan::VectorPrimaryInsert(vp) => {
            let mut rows = Vec::with_capacity(vp.rows.len().max(1));
            for entry in &vp.rows {
                let mut row = ShapedRow::new();
                row.insert(identity.to_owned(), Value::Null);
                row.insert(vp.field.clone(), Value::Null);
                for key in entry.payload_fields.keys() {
                    row.insert(key.clone(), Value::Null);
                }
                rows.push(row);
            }
            Some(finish_insert_write(
                rows,
                &vp.on_conflict_updates,
                matches!(vp.intent, VectorPrimaryInsertIntent::Upsert),
                &vp.collection,
            ))
        }
        SqlPlan::InsertSelect {
            target,
            source,
            column_map,
            source_columns,
            ..
        } => {
            if !column_map.is_empty() || !source_columns.is_empty() {
                let mut row = ShapedRow::new();
                row.insert(identity.to_owned(), Value::Null);
                for (col, _) in column_map {
                    row.insert(col.clone(), Value::Null);
                }
                for (col, _) in source_columns {
                    row.insert(col.clone(), Value::Null);
                }
                Some(OpenStarWriteSpec::InsertOnly { rows: vec![row] })
            } else {
                let probe_sqls: Vec<String> =
                    collect_plan_collections(std::slice::from_ref(source.as_ref()))
                        .into_iter()
                        .map(|c| format!("SELECT * FROM {} LIMIT 64", quote_ident(&c)))
                        .collect();
                Some(OpenStarWriteSpec::InsertAndMerge {
                    rows: Vec::new(),
                    collection: target.clone(),
                    probe_sqls,
                })
            }
        }
        SqlPlan::Update {
            collection,
            assignments,
            ..
        }
        | SqlPlan::UpdateFrom {
            collection,
            assignments,
            ..
        }
        | SqlPlan::VectorPrimaryUpdate(nodedb_sql::types::VectorPrimaryUpdatePlan {
            collection,
            assignments,
            ..
        }) => Some(OpenStarWriteSpec::ProbeExisting {
            collection: collection.clone(),
            assignments: assignments.iter().map(|(c, _)| c.clone()).collect(),
            probe_sqls: build_dml_probe_sqls(sql, collection, bound_params),
        }),
        SqlPlan::Delete { collection, .. }
        | SqlPlan::VectorPrimaryDelete(nodedb_sql::types::VectorPrimaryDeletePlan {
            collection,
            ..
        }) => Some(OpenStarWriteSpec::ProbeExisting {
            collection: collection.clone(),
            assignments: Vec::new(),
            probe_sqls: build_dml_probe_sqls(sql, collection, bound_params),
        }),
        SqlPlan::Merge(merge) => {
            let mut rows = Vec::new();
            let mut assign_cols = Vec::new();
            for clause in &merge.clauses {
                match &clause.action {
                    MergePlanAction::Update { assignments } => {
                        for (c, _) in assignments {
                            assign_cols.push(c.clone());
                        }
                    }
                    MergePlanAction::Insert { columns, .. } => {
                        let mut r = ShapedRow::new();
                        r.insert(identity.to_owned(), Value::Null);
                        for c in columns {
                            r.insert(c.clone(), Value::Null);
                        }
                        rows.push(r);
                    }
                    MergePlanAction::Delete | MergePlanAction::DoNothing => {}
                }
            }
            append_keys_to_rows(&mut rows, &assign_cols);
            Some(OpenStarWriteSpec::InsertAndMerge {
                rows,
                collection: merge.target.clone(),
                probe_sqls: build_dml_probe_sqls(sql, &merge.target, bound_params),
            })
        }
        _ => None,
    }
}

fn finish_insert_write(
    mut rows: Vec<ShapedRow>,
    on_conflict_updates: &[(String, nodedb_sql::types_expr::SqlExpr)],
    merge_existing: bool,
    collection: &str,
) -> OpenStarWriteSpec {
    let update_keys: Vec<String> = on_conflict_updates
        .iter()
        .map(|(col, _)| col.clone())
        .collect();
    append_keys_to_rows(&mut rows, &update_keys);
    if merge_existing {
        OpenStarWriteSpec::InsertAndMerge {
            rows,
            collection: collection.to_owned(),
            probe_sqls: vec![format!(
                "SELECT * FROM {} LIMIT 64",
                quote_ident(collection)
            )],
        }
    } else {
        OpenStarWriteSpec::InsertOnly { rows }
    }
}

fn sample_rows_from_pairs(
    identity: &str,
    rows: &[Vec<(String, nodedb_sql::types_expr::SqlValue)>],
) -> Vec<ShapedRow> {
    let mut out = Vec::with_capacity(rows.len().max(1));
    for row in rows {
        let mut map = ShapedRow::new();
        map.insert(identity.to_owned(), Value::Null);
        for (col, _) in row {
            map.insert(col.clone(), Value::Null);
        }
        out.push(map);
    }
    if out.is_empty() {
        let mut map = ShapedRow::new();
        map.insert(identity.to_owned(), Value::Null);
        out.push(map);
    }
    out
}

fn append_keys_to_rows(rows: &mut Vec<ShapedRow>, keys: &[String]) {
    if keys.is_empty() {
        return;
    }
    if rows.is_empty() {
        rows.push(ShapedRow::new());
    }
    for row in rows.iter_mut() {
        for key in keys {
            row.entry(key.clone()).or_insert(Value::Null);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::control::server::response_shape::schema::OutputColumn;
    use crate::control::server::response_shape::star_layout::{StarLayout, StarSpan};

    #[test]
    fn expand_open_star_places_identity_first_then_sorted_fields() {
        let schema = OutputSchema {
            columns: vec![
                OutputColumn {
                    display_name: "tag".into(),
                    lookup_key: "tag".into(),
                    ty: DdlColType::Text,
                },
                OutputColumn {
                    display_name: "id".into(),
                    lookup_key: "id".into(),
                    ty: DdlColType::Text,
                },
                OutputColumn {
                    display_name: "title".into(),
                    lookup_key: "title".into(),
                    ty: DdlColType::Text,
                },
            ],
            is_star: true,
            star: StarLayout {
                expanded: false,
                spans: vec![StarSpan {
                    columns: 1..3,
                    reach: StarReach::WholeRow,
                }],
                computed_keys: vec!["tag".into()],
            },
            cp_computed: Vec::new(),
            declared_key: Some("id".into()),
        };
        let mut row = ShapedRow::new();
        row.insert("id".into(), Value::String("a".into()));
        row.insert("title".into(), Value::String("t".into()));
        row.insert("extra".into(), Value::String("e".into()));
        row.insert("tag".into(), Value::String("computed".into()));

        let cols = expand_open_star_schema(&schema, &[row]);
        let names: Vec<&str> = cols.iter().map(|c| c.name.as_str()).collect();
        assert_eq!(names, ["tag", "id", "extra", "title"]);
    }
}
