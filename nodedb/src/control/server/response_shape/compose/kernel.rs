// SPDX-License-Identifier: BUSL-1.1

//! Pure shaping kernel over an already-decoded Data-Plane value.
//!
//! [`shape_decoded_rows`] unwraps the `{id, data}` scan envelope, redacts,
//! and either projects the SELECT list or derives the column union. It is
//! the shared core both the materialized path and every per-batch lazy
//! streaming caller (pgwire, native, http) call directly.

use std::collections::HashSet;

use nodedb_types::Value;
use nodedb_types::columnar::schema::is_reserved_bitemporal_column;

use crate::control::sequence::SequenceAccess;
use crate::data::executor::response_codec::RowContext;

use super::super::project::push_flat_rows;
use super::super::redaction::RedactionCtx;
use super::super::schema::OutputSchema;
use super::super::stamp::{NoSequenceAccess, stamp_rows};
use super::super::types::{DdlColType, ShapedRow, ShapedRows};

/// Pure shaping core: given an already-decoded Data-Plane value, unwrap the
/// `{id, data}` scan envelope via `push_flat_rows`, then either select the
/// named SELECT-list columns when a projection is given. A star over closed
/// relations returns their storage order. Any other star derives the
/// identity-first column union across all rows.
///
/// Callers needing the composed materialized-shaping order (KV wrap, vector
/// translation, payload decode) use `shape_response_materialized`; this
/// function does none of that. A streamed scan batch has no plan to KV-wrap
/// or vector-translate but still needs the same envelope-unwrap + projection
/// logic applied per batch, so streaming callers call this directly.
///
/// `context` is the row shape of the payload's producer: only
/// [`RowContext::ScanEnvelope`] rows are unwrapped.
///
/// `sequences` resolves the sequence accessors of the projection's
/// Control-Plane computed columns (`cp_computed`). An accessor call with
/// `None` is an error: the alias would otherwise project as NULL.
pub fn shape_decoded_rows(
    decoded: Value,
    context: RowContext,
    projection: Option<&OutputSchema>,
    redaction: Option<RedactionCtx<'_>>,
    sequences: Option<&dyn SequenceAccess>,
    crs_set: &nodedb_crs::CustomCrsSet,
) -> crate::Result<ShapedRows> {
    let mut rows = Vec::new();
    push_flat_rows(
        decoded,
        context,
        OutputSchema::identity_column(projection),
        &mut rows,
    )?;

    // Column-level redaction runs on the flat row maps, AFTER the scan
    // envelope is unwrapped and BEFORE any projection or column derivation.
    //
    // After projection, `SELECT email AS contact` would have renamed the
    // field out from under its rule; after column derivation, a
    // `RedactionMode::Null` column would be missing from a `SELECT *` result
    // instead of present and null. Both orderings deliver data the policy
    // says to withhold, so the hook belongs exactly here.
    redact_rows(redaction.as_ref(), &mut rows);

    // Control-Plane computed columns are stamped onto the flat rows AFTER
    // redaction (an expression reads the values the policy lets through)
    // and BEFORE projection (the projection drops the pass-through base
    // columns the expression reads and keeps only the alias).
    stamp_computed_columns(
        projection,
        &mut rows,
        sequences,
        &nodedb_crs::CrsContext::new(crs_set),
    )?;

    match projection {
        Some(s) if !s.is_star && !s.columns.is_empty() => {
            let lookup_keys: Vec<String> = s.columns.iter().map(|c| c.lookup_key.clone()).collect();
            let display_names: Vec<String> =
                s.columns.iter().map(|c| c.display_name.clone()).collect();
            let column_types: Vec<DdlColType> = s.columns.iter().map(|c| c.ty).collect();
            project_typed_rows(&rows, &lookup_keys, display_names, column_types)
        }
        // A star over closed relations returns their storage order and declared
        // column types. A star over an open relation reads its columns from the
        // rows, keeping declared types for declared columns and `Text` for
        // undeclared fields. Both keep each named entry in its SELECT-list
        // place.
        Some(s) if s.is_star && !s.star.spans.is_empty() => {
            let cols = if s.star.expanded {
                super::star::expanded_star_columns(s, &rows)
            } else {
                super::star::row_star_columns(s, &rows, OutputSchema::identity_column(projection))
            };
            project_typed_rows(
                &rows,
                &cols.lookup_keys,
                cols.display_names,
                cols.column_types,
            )
        }
        _ => {
            // Star / derived columns come from rows with no catalog type, so
            // they stay TEXT — typing them would regress `SELECT *` on
            // schemaless collections.
            let columns = derive_columns(&rows, OutputSchema::identity_column(projection));
            let column_types = ShapedRows::text_types(columns.len());
            Ok(ShapedRows::from_rows(columns, column_types, rows))
        }
    }
}

/// Project `rows` onto `(lookup_keys, display_names)` while preserving
/// `column_types` and validating declared integer widths.
fn project_typed_rows(
    rows: &[ShapedRow],
    lookup_keys: &[String],
    display_names: Vec<String>,
    column_types: Vec<DdlColType>,
) -> crate::Result<ShapedRows> {
    // Row cells are stored under per-column unique keys, not display names:
    // duplicate display names (`SELECT w.id, b.id` → `id`, `id`) would collide
    // in the row map and collapse both wire columns to the last value.
    // Encoders re-derive the same keys via `cell_keys` when reading cells.
    let keys = super::super::project::cell_keys(&display_names);
    let mut projected_rows: Vec<ShapedRow> = rows
        .iter()
        .map(|row| project_row(row, lookup_keys, &display_names, &keys))
        .collect();
    // An integer cell is checked at the width its column announces:
    // a `SUM` over `integer` past `i64` is "bigint out of range".
    super::super::int_fit::fit_integer_cells(&keys, &column_types, &mut projected_rows)?;
    Ok(ShapedRows::from_rows(
        display_names,
        column_types,
        projected_rows,
    ))
}

/// Stamp the projection's Control-Plane computed columns onto the flat rows.
///
/// A projection with no computed column is a no-op whatever `sequences` is.
/// A caller with no session sequence state (a per-batch stream, gateway
/// forwarding, a clone merge) passes `None`. A column that calls no sequence
/// accessor evaluates there all the same. A sequence accessor call is
/// refused, never shipped as NULL under the alias.
pub(in crate::control::server::response_shape) fn stamp_computed_columns(
    projection: Option<&OutputSchema>,
    rows: &mut [ShapedRow],
    sequences: Option<&dyn SequenceAccess>,
    crs: &nodedb_crs::CrsContext<'_>,
) -> crate::Result<()> {
    let Some(schema) = projection.filter(|s| !s.cp_computed.is_empty()) else {
        return Ok(());
    };
    let access: &dyn SequenceAccess = match sequences {
        Some(access) => access,
        None => &NoSequenceAccess,
    };
    stamp_rows(rows, &schema.cp_computed, access, crs)
}

/// Apply the statement's column-level redaction policy to every flat row.
///
/// A `None` context means the producer has no requester identity in scope and
/// therefore no roles to evaluate a policy against.
pub(in crate::control::server::response_shape) fn redact_rows(
    redaction: Option<&RedactionCtx<'_>>,
    rows: &mut [ShapedRow],
) {
    let Some(ctx) = redaction else {
        return;
    };
    for row in rows.iter_mut() {
        ctx.store
            .apply_flat_row_typed(ctx.tenant_id, ctx.roles, ctx.collections, row);
    }
}

/// Select and rename one flat row's fields per the projection lists, trying
/// each candidate key in order: the full lookup key, then the bare
/// (post-dot) column name, then the SELECT alias.
///
/// Cells are inserted under `cell_keys` (unique per column, see
/// [`super::super::project::cell_keys`]) rather than the display names, which
/// may repeat across columns and would otherwise collapse in the output map.
pub(in crate::control::server::response_shape) fn project_row(
    row: &ShapedRow,
    lookup_keys: &[String],
    display_names: &[String],
    cell_keys: &[String],
) -> ShapedRow {
    let mut out = ShapedRow::new();
    for (i, lookup_key) in lookup_keys.iter().enumerate() {
        let bare = lookup_key
            .rfind('.')
            .map(|dot_pos| &lookup_key[dot_pos + 1..])
            .unwrap_or(lookup_key.as_str());
        let display_name = display_names
            .get(i)
            .map(String::as_str)
            .unwrap_or(lookup_key.as_str());
        let value = row
            .get(lookup_key.as_str())
            .or_else(|| {
                if bare != lookup_key {
                    row.get(bare)
                } else {
                    None
                }
            })
            .or_else(|| {
                if display_name != lookup_key.as_str() && display_name != bare {
                    row.get(display_name)
                } else {
                    None
                }
            })
            .cloned()
            .unwrap_or(Value::Null);
        let cell_key = cell_keys.get(i).map(String::as_str).unwrap_or(display_name);
        out.insert(cell_key.to_string(), value);
    }
    out
}

/// Derive the identity-first column union across all rows: `identity` first
/// when the first row has it, then each row's remaining keys in first-seen
/// order.
///
/// This is the order of a star over a schemaless relation. A schemaless
/// document body is a map, so it keeps no field order. The write order of
/// the fields is not stored. Within one row the keys come in byte order,
/// the order a `ShapedRow` iterates in.
/// That order is the same on every run, every node and every protocol.
///
/// Membership lives in a set beside the vec. Rescanning the vec instead
/// makes the union quadratic in the number of distinct columns.
pub(super) fn derive_columns(rows: &[ShapedRow], identity: &str) -> Vec<String> {
    let mut cols: Vec<String> = Vec::new();
    let mut seen: HashSet<&str> = HashSet::new();
    if let Some(first) = rows.first() {
        if first.contains_key(identity) {
            cols.push(identity.to_string());
            seen.insert(identity);
        }
        for key in first.keys() {
            if key != identity && !is_hidden_row_key(key) {
                cols.push(key.clone());
                seen.insert(key.as_str());
            }
        }
    }
    for row in rows.iter().skip(1) {
        for key in row.keys() {
            if !is_hidden_row_key(key) && seen.insert(key.as_str()) {
                cols.push(key.clone());
            }
        }
    }
    cols
}

/// Whether a star leaves out the row key `key`.
///
/// The strict `__*_ms` slots stay hidden. So does every working key a plan
/// adds for its own use, such as the row number `DISTINCT ON` filters on.
/// Every tail keeps a working key, so rows leave the query with it and the
/// star drops it here.
pub(super) fn is_hidden_row_key(key: &str) -> bool {
    is_reserved_bitemporal_column(key) || nodedb_query::working_field::is_working_field(key)
}

/// A result set with no columns and no rows.
pub(in crate::control::server::response_shape) fn empty_shaped() -> ShapedRows {
    ShapedRows::from_rows(Vec::new(), Vec::new(), Vec::new())
}

/// A single `result` text column holding one row of `text`.
pub(in crate::control::server::response_shape) fn single_result_row(text: String) -> ShapedRows {
    let mut row = ShapedRow::new();
    row.insert("result".to_string(), Value::String(text));
    ShapedRows::from_rows(
        vec!["result".to_string()],
        ShapedRows::text_types(1),
        vec![row],
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::control::security::redaction::{
        RedactionMode, RedactionPolicy, RedactionRule, RedactionStore,
    };
    use crate::control::server::response_shape::schema::OutputColumn;
    use crate::control::server::response_shape::star_layout::{StarLayout, StarReach, StarSpan};
    use nodedb_types::NdbDateTime;

    fn text(s: &str) -> Value {
        Value::String(s.to_string())
    }

    fn row_of_pairs(pairs: &[(&str, Value)]) -> ShapedRow {
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_string(), v.clone()))
            .collect()
    }

    /// Two projected columns sharing the display name `id` (`SELECT w.id,
    /// b.id`) must keep both values in the shaped row instead of collapsing
    /// to the last table's value.
    #[test]
    fn project_row_keeps_both_columns_with_duplicate_display_names() {
        let row = row_of_pairs(&[("w.id", text("w1")), ("b.id", text("b1"))]);

        let lookup_keys = vec!["w.id".to_string(), "b.id".to_string()];
        let display_names = vec!["id".to_string(), "id".to_string()];
        let keys = crate::control::server::response_shape::project::cell_keys(&display_names);

        let out = project_row(&row, &lookup_keys, &display_names, &keys);
        assert_eq!(out.len(), 2, "both cells must survive the projection");
        assert_eq!(out.get("id"), Some(&text("w1")));
        assert_eq!(out.get("id_1"), Some(&text("b1")));
    }

    // ── Column-level redaction ──────────────────────────────────────────

    fn policy(collection: &str, role: &str, field: &str, mode: RedactionMode) -> RedactionPolicy {
        RedactionPolicy {
            name: format!("{collection}_{role}_{field}"),
            tenant_id: 1,
            collection: collection.into(),
            display_collection: collection.into(),
            for_role: role.into(),
            rules: vec![RedactionRule {
                field: field.into(),
                mode,
            }],
        }
    }

    fn store_with(policies: Vec<RedactionPolicy>) -> RedactionStore {
        let store = RedactionStore::new();
        for p in policies {
            store.create_policy(p);
        }
        store
    }

    fn ctx<'a>(
        store: &'a RedactionStore,
        roles: &'a [String],
        collections: &'a [(String, String)],
    ) -> RedactionCtx<'a> {
        RedactionCtx {
            store,
            tenant_id: 1,
            roles,
            collections,
        }
    }

    fn named_projection(pairs: &[(&str, &str)]) -> OutputSchema {
        OutputSchema {
            columns: pairs
                .iter()
                .map(|(lookup, display)| OutputColumn {
                    display_name: (*display).to_string(),
                    lookup_key: (*lookup).to_string(),
                    ty: DdlColType::Text,
                })
                .collect(),
            is_star: false,
            star: Default::default(),
            cp_computed: Vec::new(),
            declared_key: None,
        }
    }

    /// `schema` with one star over `span` that expands into closed relations
    /// and reaches `reach`.
    fn with_expanded_star(
        schema: OutputSchema,
        span: std::ops::Range<usize>,
        reach: StarReach,
    ) -> OutputSchema {
        OutputSchema {
            is_star: true,
            star: StarLayout {
                expanded: true,
                spans: vec![StarSpan {
                    columns: span,
                    reach,
                }],
                computed_keys: Vec::new(),
            },
            ..schema
        }
    }

    /// One decoded row: a one-element array holding the object `pairs`.
    fn one_row(pairs: &[(&str, Value)]) -> Value {
        let object = pairs
            .iter()
            .map(|(k, v)| ((*k).to_string(), v.clone()))
            .collect();
        Value::Array(vec![Value::Object(object)])
    }

    /// A `Mask` rule redacts for the role that holds the policy.
    #[test]
    fn mask_rule_redacts_for_the_policy_role() {
        let store = store_with(vec![policy(
            "users",
            "support",
            "email",
            RedactionMode::Mask("***".into()),
        )]);
        let roles = vec!["support".to_string()];
        let sources = vec![(String::new(), "users".to_string())];
        let decoded = one_row(&[("email", text("a@b.c")), ("name", text("Alice"))]);

        let shaped = shape_decoded_rows(
            decoded,
            RowContext::Flat,
            None,
            Some(ctx(&store, &roles, &sources)),
            None,
            nodedb_crs::CustomCrsSet::empty(),
        )
        .expect("shape rows");
        assert_eq!(shaped.rows[0]["email"], text("***"));
        assert_eq!(shaped.rows[0]["name"], text("Alice"));
    }

    /// A role with no policy sees the value in the clear, and the rows are
    /// otherwise identical to the unredacted shaping.
    #[test]
    fn role_without_a_policy_passes_rows_through_unchanged() {
        let store = store_with(vec![policy(
            "users",
            "support",
            "email",
            RedactionMode::Mask("***".into()),
        )]);
        let roles = vec!["analyst".to_string()];
        let sources = vec![(String::new(), "users".to_string())];
        let decoded = one_row(&[("email", text("a@b.c")), ("name", text("Alice"))]);

        let baseline = shape_decoded_rows(
            decoded.clone(),
            RowContext::Flat,
            None,
            None,
            None,
            nodedb_crs::CustomCrsSet::empty(),
        )
        .expect("shape rows");
        let shaped = shape_decoded_rows(
            decoded,
            RowContext::Flat,
            None,
            Some(ctx(&store, &roles, &sources)),
            None,
            nodedb_crs::CustomCrsSet::empty(),
        )
        .expect("shape rows");
        assert_eq!(shaped.rows, baseline.rows);
        assert_eq!(shaped.columns, baseline.columns);
    }

    /// `SELECT email AS contact` must still be redacted: the rule names the
    /// stored field, and redaction runs before the projection renames it.
    #[test]
    fn select_alias_does_not_escape_the_rule() {
        let store = store_with(vec![policy(
            "users",
            "support",
            "email",
            RedactionMode::Mask("***".into()),
        )]);
        let roles = vec!["support".to_string()];
        let sources = vec![(String::new(), "users".to_string())];
        let decoded = one_row(&[("email", text("a@b.c"))]);
        let projection = named_projection(&[("email", "contact")]);

        let shaped = shape_decoded_rows(
            decoded,
            RowContext::Flat,
            Some(&projection),
            Some(ctx(&store, &roles, &sources)),
            None,
            nodedb_crs::CustomCrsSet::empty(),
        )
        .expect("shape rows");
        assert_eq!(shaped.columns, vec!["contact".to_string()]);
        assert_eq!(shaped.rows[0]["contact"], text("***"));
    }

    /// Two joined collections both carry `id`, but only the left side has a
    /// rule. Matching the bare name would redact the right side too.
    #[test]
    fn join_redacts_only_the_side_the_rule_belongs_to() {
        let store = store_with(vec![policy(
            "workspaces",
            "support",
            "id",
            RedactionMode::Mask("***".into()),
        )]);
        let roles = vec!["support".to_string()];
        let sources = vec![
            ("w".to_string(), "workspaces".to_string()),
            ("b".to_string(), "boards".to_string()),
        ];
        let decoded = one_row(&[("w.id", text("w1")), ("b.id", text("b1"))]);
        let projection = named_projection(&[("w.id", "id"), ("b.id", "id")]);

        let shaped = shape_decoded_rows(
            decoded,
            RowContext::Flat,
            Some(&projection),
            Some(ctx(&store, &roles, &sources)),
            None,
            nodedb_crs::CustomCrsSet::empty(),
        )
        .expect("shape rows");
        // `cell_keys` suffixes the duplicate display name.
        assert_eq!(shaped.rows[0]["id"], text("***"));
        assert_eq!(shaped.rows[0]["id_1"], text("b1"));
    }

    /// `RedactionMode::Null` must leave the column in a `SELECT *` result,
    /// valued null — removing the key would drop it from the derived schema.
    #[test]
    fn star_keeps_a_null_redacted_column_in_the_schema() {
        let store = store_with(vec![policy(
            "users",
            "support",
            "email",
            RedactionMode::Null,
        )]);
        let roles = vec!["support".to_string()];
        let sources = vec![(String::new(), "users".to_string())];
        let decoded = one_row(&[("id", text("u1")), ("email", text("a@b.c"))]);

        let shaped = shape_decoded_rows(
            decoded,
            RowContext::Flat,
            None,
            Some(ctx(&store, &roles, &sources)),
            None,
            nodedb_crs::CustomCrsSet::empty(),
        )
        .expect("shape rows");
        assert!(
            shaped.columns.contains(&"email".to_string()),
            "redacted column must stay in the derived SELECT * schema"
        );
        assert_eq!(shaped.rows[0]["email"], Value::Null);
    }

    /// Duplicate-free projections still store cells under the display name
    /// (`cell_keys` is the identity), so existing readers are unaffected.
    #[test]
    fn project_row_uses_display_names_when_unique() {
        let row = row_of_pairs(&[("w.id", text("w1")), ("b.title", text("t"))]);

        let lookup_keys = vec!["w.id".to_string(), "b.title".to_string()];
        let display_names = vec!["id".to_string(), "title".to_string()];
        let keys = crate::control::server::response_shape::project::cell_keys(&display_names);

        let out = project_row(&row, &lookup_keys, &display_names, &keys);
        assert_eq!(out.get("id"), Some(&text("w1")));
        assert_eq!(out.get("title"), Some(&text("t")));
    }

    /// A typed instant cell passes through projection as itself; its
    /// ISO-8601 text is the protocol edge's rendering, not the kernel's.
    #[test]
    fn an_instant_cell_survives_projection_as_a_typed_value() {
        let at = NdbDateTime::from_micros(1_583_402_400_000_000);
        let decoded = one_row(&[("at", Value::NaiveDateTime(at)), ("id", text("r1"))]);
        let projection = named_projection(&[("at", "at")]);

        let shaped = shape_decoded_rows(
            decoded,
            RowContext::Flat,
            Some(&projection),
            None,
            None,
            nodedb_crs::CustomCrsSet::empty(),
        )
        .expect("shape rows");
        assert_eq!(shaped.rows[0]["at"], Value::NaiveDateTime(at));
        assert_eq!(
            crate::control::server::response_shape::cell::value_to_wire_json(&shaped.rows[0]["at"]),
            serde_json::Value::String("2020-03-05T10:00:00.000000Z".into())
        );
    }

    fn row_of(keys: &[&str]) -> ShapedRow {
        keys.iter().map(|k| ((*k).to_string(), text(k))).collect()
    }

    /// Column order is user-visible: `id` first when the first row has it,
    /// then every other column in the order it is first seen, scanning rows in
    /// order. Overlapping and disjoint rows must not reorder or duplicate.
    ///
    /// Every `row_of` list here is already in ascending key order, so the
    /// within-row iteration order is the sorted order a `ShapedRow` iterates
    /// in; what this pins is the cross-row order.
    #[test]
    fn derive_columns_pins_id_first_then_first_seen_order() {
        let rows = vec![
            row_of(&["a", "b", "id"]),
            row_of(&["a", "z"]),
            row_of(&["b", "y"]),
            row_of(&["q"]),
        ];

        assert_eq!(
            derive_columns(&rows, "id"),
            vec!["id", "a", "b", "z", "y", "q"],
            "id leads; later rows append only their newly-seen columns"
        );
    }

    #[test]
    fn derive_columns_without_id_keeps_the_first_rows_columns_leading() {
        let rows = vec![row_of(&["a", "b"]), row_of(&["c", "id"])];

        assert_eq!(
            derive_columns(&rows, "id"),
            vec!["a", "b", "c", "id"],
            "a late `id` appends where it is first seen; it is not hoisted"
        );
    }

    #[test]
    fn derive_columns_skips_reserved_bitemporal_columns() {
        let rows = vec![
            row_of(&["__system_from_ms", "id"]),
            row_of(&["__valid_from_ms", "name"]),
        ];

        assert_eq!(derive_columns(&rows, "id"), vec!["id", "name"]);
    }

    /// A declared key leads a schemaless star the way `id` does.
    #[test]
    fn derive_columns_puts_a_declared_key_first() {
        let rows = vec![row_of(&["name", "qty", "sku"])];

        assert_eq!(derive_columns(&rows, "sku"), vec!["sku", "name", "qty"]);
    }

    fn star_projection(columns: &[&str]) -> OutputSchema {
        let named = named_projection(
            &columns
                .iter()
                .map(|c| (*c, *c))
                .collect::<Vec<(&str, &str)>>(),
        );
        with_expanded_star(named, 0..columns.len(), StarReach::WholeRow)
    }

    /// An expanded star returns the announced storage order, not byte order.
    /// A column no row carries is present and null.
    #[test]
    fn an_expanded_star_returns_storage_order() {
        let decoded = Value::Array(vec![
            Value::Object(
                [("a", 1), ("b", 2), ("id", 3)]
                    .into_iter()
                    .map(|(k, v)| (k.to_string(), Value::Integer(v)))
                    .collect(),
            ),
            Value::Object(
                [("a", 4), ("id", 6)]
                    .into_iter()
                    .map(|(k, v)| (k.to_string(), Value::Integer(v)))
                    .collect(),
            ),
        ]);
        let projection = star_projection(&["b", "a", "id"]);

        let shaped = shape_decoded_rows(
            decoded,
            RowContext::Flat,
            Some(&projection),
            None,
            None,
            nodedb_crs::CustomCrsSet::empty(),
        )
        .expect("shape rows");
        assert_eq!(shaped.columns, vec!["b", "a", "id"]);
        assert_eq!(shaped.column_types, ShapedRows::text_types(3));
        assert_eq!(shaped.rows[0]["b"], Value::Integer(2));
        assert_eq!(shaped.rows[1]["b"], Value::Null);
    }

    /// `SELECT *, a FROM t` repeats `a`. Both cells keep the value under
    /// unique cell keys.
    #[test]
    fn an_expanded_star_repeats_a_named_column() {
        let decoded = one_row(&[("a", text("1")), ("b", text("2"))]);
        let projection = with_expanded_star(
            named_projection(&[("a", "a"), ("b", "b"), ("a", "a")]),
            0..2,
            StarReach::WholeRow,
        );

        let shaped = shape_decoded_rows(
            decoded,
            RowContext::Flat,
            Some(&projection),
            None,
            None,
            nodedb_crs::CustomCrsSet::empty(),
        )
        .expect("shape rows");
        assert_eq!(shaped.columns, vec!["a", "b", "a"]);
        let keys = shaped.cell_keys();
        assert_eq!(keys, vec!["a", "b", "a_1"]);
        assert_eq!(shaped.rows[0]["a"], text("1"));
        assert_eq!(shaped.rows[0]["a_1"], text("1"));
    }

    /// A join star reads each side under its qualified key and displays the
    /// bare name. Two sides that share a name keep both cells.
    #[test]
    fn an_expanded_join_star_keeps_both_sides_of_a_shared_name() {
        let decoded = one_row(&[
            ("l.id", text("l1")),
            ("l.v", text("lv")),
            ("r.id", text("r1")),
        ]);
        let projection = with_expanded_star(
            named_projection(&[("l.id", "id"), ("l.v", "v"), ("r.id", "id")]),
            0..3,
            StarReach::Sides(vec!["l".into(), "r".into()]),
        );

        let shaped = shape_decoded_rows(
            decoded,
            RowContext::Flat,
            Some(&projection),
            None,
            None,
            nodedb_crs::CustomCrsSet::empty(),
        )
        .expect("shape rows");
        assert_eq!(shaped.columns, vec!["id", "v", "id"]);
        let keys = shaped.cell_keys();
        assert_eq!(shaped.rows[0][keys[0].as_str()], text("l1"));
        assert_eq!(shaped.rows[0][keys[2].as_str()], text("r1"));
    }

    // ── Control-Plane computed columns ──────────────────────────────────

    /// Answers every accessor with a fixed value.
    struct FixedAccess(i64);

    impl SequenceAccess for FixedAccess {
        fn nextval(&self, _name: &str) -> crate::Result<i64> {
            Ok(self.0)
        }
        fn currval(&self, _name: &str) -> crate::Result<i64> {
            Ok(self.0)
        }
        fn setval(&self, _name: &str, value: i64) -> crate::Result<i64> {
            Ok(value)
        }
    }

    /// `SELECT id, nextval('s') AS n FROM t`: the projection announces `n`,
    /// the row carries only `id`, and the stamped value projects under `n`.
    fn cp_computed_projection() -> OutputSchema {
        let mut projection = named_projection(&[("id", "id"), ("n", "n")]);
        projection.cp_computed = vec![
            crate::control::server::response_shape::schema::CpComputedColumn {
                alias: "n".to_string(),
                expr: crate::bridge::expr_eval::SqlExpr::Function {
                    name: "nextval".to_string(),
                    args: vec![crate::bridge::expr_eval::SqlExpr::Literal(text("s"))],
                },
            },
        ];
        projection
    }

    #[test]
    fn a_computed_column_is_stamped_before_projection() {
        let decoded = one_row(&[("id", text("r1"))]);
        let projection = cp_computed_projection();
        let access = FixedAccess(41);

        let shaped = shape_decoded_rows(
            decoded,
            RowContext::Flat,
            Some(&projection),
            None,
            Some(&access),
            nodedb_crs::CustomCrsSet::empty(),
        )
        .expect("shape rows");
        assert_eq!(shaped.columns, vec!["id".to_string(), "n".to_string()]);
        assert_eq!(shaped.rows[0]["n"], Value::Integer(41));
    }

    #[test]
    fn a_computed_column_without_sequence_access_is_an_error_not_a_null() {
        let decoded = one_row(&[("id", text("r1"))]);
        let projection = cp_computed_projection();

        let err = shape_decoded_rows(
            decoded,
            RowContext::Flat,
            Some(&projection),
            None,
            None,
            nodedb_crs::CustomCrsSet::empty(),
        )
        .expect_err("must refuse");
        assert!(matches!(err, crate::Error::FeatureNotSupported { .. }));
    }

    /// `SELECT to_jsonb(*) AS document FROM t WHERE id = 'r1'`: the whole row
    /// is one typed object, and no sequence access is needed to build it.
    #[test]
    fn a_whole_row_column_needs_no_sequence_access() {
        use crate::bridge::expr_eval::SqlExpr;
        let decoded = one_row(&[("id", text("r1")), ("n", Value::Integer(5))]);
        let mut projection = named_projection(&[("document", "document")]);
        projection.cp_computed = vec![
            crate::control::server::response_shape::schema::CpComputedColumn {
                alias: "document".to_string(),
                expr: SqlExpr::Function {
                    name: "to_jsonb".to_string(),
                    args: vec![SqlExpr::Column(
                        nodedb_query::expr::WHOLE_ROW_COLUMN.to_string(),
                    )],
                },
            },
        ];

        let shaped = shape_decoded_rows(
            decoded,
            RowContext::Flat,
            Some(&projection),
            None,
            None,
            nodedb_crs::CustomCrsSet::empty(),
        )
        .expect("an accessor-free column evaluates without sequence access");
        assert_eq!(shaped.columns, vec!["document".to_string()]);
        let Value::Object(document) = &shaped.rows[0]["document"] else {
            panic!("the whole row is an object: {:?}", shaped.rows[0]);
        };
        assert_eq!(document.get("id"), Some(&text("r1")));
        assert_eq!(document.get("n"), Some(&Value::Integer(5)));
    }

    #[test]
    fn expanded_star_preserves_declared_types_and_defaults_uncovered_to_text() {
        let decoded = one_row(&[
            ("id", Value::Integer(1)),
            ("age", Value::Integer(10)),
            ("active", Value::Bool(true)),
            ("emb", Value::Array(vec![Value::Float(0.1)])),
            ("_ts_system", Value::Integer(99)),
        ]);
        let projection = with_expanded_star(
            OutputSchema {
                columns: vec![
                    crate::control::server::response_shape::schema::OutputColumn {
                        display_name: "id".into(),
                        lookup_key: "id".into(),
                        ty: DdlColType::Int4,
                    },
                    crate::control::server::response_shape::schema::OutputColumn {
                        display_name: "age".into(),
                        lookup_key: "age".into(),
                        ty: DdlColType::Int4,
                    },
                    crate::control::server::response_shape::schema::OutputColumn {
                        display_name: "active".into(),
                        lookup_key: "active".into(),
                        ty: DdlColType::Bool,
                    },
                    crate::control::server::response_shape::schema::OutputColumn {
                        display_name: "emb".into(),
                        lookup_key: "emb".into(),
                        ty: DdlColType::Float4Array,
                    },
                ],
                ..OutputSchema::default()
            },
            0..4,
            StarReach::WholeRow,
        );

        let shaped = shape_decoded_rows(
            decoded,
            RowContext::Flat,
            Some(&projection),
            None,
            None,
            nodedb_crs::CustomCrsSet::empty(),
        )
        .expect("shape rows");
        assert_eq!(
            shaped.columns,
            vec!["id", "age", "active", "emb", "_ts_system"]
        );
        assert_eq!(
            shaped.column_types,
            vec![
                DdlColType::Int4,
                DdlColType::Int4,
                DdlColType::Bool,
                DdlColType::Float4Array,
                DdlColType::Text,
            ]
        );
    }

    #[test]
    fn open_star_preserves_declared_column_types_and_types_dynamic_as_text() {
        let decoded = one_row(&[
            ("id", text("a")),
            ("age", Value::Integer(10)),
            ("extra", text("dyn")),
        ]);
        let projection = OutputSchema {
            columns: vec![
                crate::control::server::response_shape::schema::OutputColumn {
                    display_name: "id".into(),
                    lookup_key: "id".into(),
                    ty: DdlColType::Text,
                },
                crate::control::server::response_shape::schema::OutputColumn {
                    display_name: "age".into(),
                    lookup_key: "age".into(),
                    ty: DdlColType::Int4,
                },
            ],
            is_star: true,
            star: StarLayout {
                expanded: false,
                spans: vec![StarSpan {
                    columns: 0..2,
                    reach: StarReach::WholeRow,
                }],
                computed_keys: Vec::new(),
            },
            ..OutputSchema::default()
        };

        let shaped = shape_decoded_rows(
            decoded,
            RowContext::Flat,
            Some(&projection),
            None,
            None,
            nodedb_crs::CustomCrsSet::empty(),
        )
        .expect("shape rows");
        assert_eq!(shaped.columns, vec!["id", "age", "extra"]);
        assert_eq!(
            shaped.column_types,
            vec![DdlColType::Text, DdlColType::Int4, DdlColType::Text]
        );
    }
}
