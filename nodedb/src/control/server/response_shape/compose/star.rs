// SPDX-License-Identifier: BUSL-1.1

//! The output columns of a projection that holds a `*`.
//!
//! Each function returns the lookup key and the display name of every output
//! column, in order. A named entry keeps its SELECT-list place. Each `*`
//! fills the place its span marks.

use std::borrow::Cow;
use std::collections::HashSet;

use super::super::schema::OutputSchema;
use super::super::star_layout::{StarSpan, StarSpanSide};
use super::super::types::{DdlColType, ShapedRow};

/// Resolved column lists for a projection containing `*`: lookup keys,
/// client-facing display names, and per-column wire types in parallel.
pub(in crate::control::server::response_shape) struct StarColumns {
    pub lookup_keys: Vec<String>,
    pub display_names: Vec<String>,
    pub column_types: Vec<DdlColType>,
}

/// The columns of a projection whose stars expand into closed relations.
///
/// Every announced column comes in order, preserving its declared `DdlColType`.
/// After each star's span come the row keys that star reaches and no column
/// reads, in first-seen order, typed as `DdlColType::Text`. An engine-added
/// column stays visible that way: the audit triple of a document version is
/// one. A key of a join side the star does not reach stays out. The strict
/// `__*_ms` slots and every working key stay hidden.
pub(in crate::control::server::response_shape) fn expanded_star_columns(
    schema: &OutputSchema,
    rows: &[ShapedRow],
) -> StarColumns {
    // `project_row` reads a column under its lookup key, its bare name or
    // its display name, so a row key that matches any of them is covered.
    let mut covered: HashSet<Cow<'_, str>> = HashSet::new();
    for column in &schema.columns {
        let lookup = column.lookup_key.as_str();
        covered.insert(Cow::Borrowed(lookup));
        covered.insert(Cow::Borrowed(lookup.rsplit('.').next().unwrap_or(lookup)));
        if let Some((prefix, _)) = lookup.rsplit_once('.') {
            covered.insert(Cow::Owned(format!("{prefix}.{}", column.display_name)));
        }
        covered.insert(Cow::Borrowed(column.display_name.as_str()));
    }
    let mut lookup_keys = Vec::with_capacity(schema.columns.len());
    let mut display_names = Vec::with_capacity(schema.columns.len());
    let mut column_types = Vec::with_capacity(schema.columns.len());
    for position in 0..=schema.columns.len() {
        for span in schema
            .star
            .spans
            .iter()
            .filter(|s| s.columns.end == position)
        {
            for row in rows {
                for key in row.keys() {
                    if !super::kernel::is_hidden_row_key(key)
                        && span.reach.reaches(key)
                        && !covered.contains(key.as_str())
                        && !schema.star.computed_keys.contains(key)
                    {
                        covered.insert(Cow::Borrowed(key.as_str()));
                        lookup_keys.push(key.clone());
                        display_names.push(shown(span.reach.display_name(key)));
                        column_types.push(DdlColType::Text);
                    }
                }
            }
        }
        if let Some(column) = schema.columns.get(position) {
            lookup_keys.push(column.lookup_key.clone());
            display_names.push(column.display_name.clone());
            column_types.push(column.ty);
        }
    }
    StarColumns {
        lookup_keys,
        display_names,
        column_types,
    }
}

/// The columns of a projection whose stars read their columns from the rows.
///
/// Each star lists the identity-first union of the row keys it reaches, as
/// a schemaless `SELECT *` does. A key matching a declared column in that
/// star's span keeps its declared `DdlColType`; undeclared dynamic fields
/// default to `DdlColType::Text`. A key a computed entry writes is not a
/// stored field, so no star lists it. A named entry keeps its place and
/// declared `DdlColType`, and repeats a column a star also lists, as
/// PostgreSQL does.
pub(in crate::control::server::response_shape) fn row_star_columns(
    schema: &OutputSchema,
    rows: &[ShapedRow],
    identity: &str,
) -> StarColumns {
    let derived = super::kernel::derive_columns(rows, identity);
    let mut lookup_keys = Vec::with_capacity(schema.columns.len() + derived.len());
    let mut display_names = Vec::with_capacity(schema.columns.len() + derived.len());
    let mut column_types = Vec::with_capacity(schema.columns.len() + derived.len());
    for position in 0..=schema.columns.len() {
        for span in schema
            .star
            .spans
            .iter()
            .filter(|s| s.columns.start == position)
        {
            push_span_columns(
                schema,
                span,
                &derived,
                rows,
                &mut lookup_keys,
                &mut display_names,
                &mut column_types,
            );
        }
        let in_star = schema
            .star
            .spans
            .iter()
            .any(|s| s.columns.contains(&position));
        if let Some(column) = schema.columns.get(position).filter(|_| !in_star) {
            lookup_keys.push(column.lookup_key.clone());
            display_names.push(column.display_name.clone());
            column_types.push(column.ty);
        }
    }
    StarColumns {
        lookup_keys,
        display_names,
        column_types,
    }
}

fn push_span_columns(
    schema: &OutputSchema,
    span: &StarSpan,
    derived: &[String],
    rows: &[ShapedRow],
    lookup_keys: &mut Vec<String>,
    display_names: &mut Vec<String>,
    column_types: &mut Vec<DdlColType>,
) {
    if !span.sides.is_empty() {
        for (index, side) in span.sides.iter().enumerate() {
            push_side_columns(
                schema,
                side,
                derived,
                rows,
                lookup_keys,
                display_names,
                column_types,
            );
            if !span.shows_fields_of_no_side(index) {
                continue;
            }
            for key in derived {
                if span.names_no_side(key) && !schema.star.computed_keys.contains(key) {
                    lookup_keys.push(key.clone());
                    display_names.push(shown(key));
                    column_types.push(DdlColType::Text);
                }
            }
        }
        return;
    }
    let declared_span = schema.columns.get(span.columns.clone()).unwrap_or(&[]);
    for key in derived {
        if span.reach.reaches(key) && !schema.star.computed_keys.contains(key) {
            let ty = declared_span
                .iter()
                .find(|c| c.lookup_key == *key)
                .map_or(DdlColType::Text, |c| c.ty);
            lookup_keys.push(key.clone());
            display_names.push(shown(span.reach.display_name(key)));
            column_types.push(ty);
        }
    }
}

fn push_side_columns(
    schema: &OutputSchema,
    side: &StarSpanSide,
    derived: &[String],
    rows: &[ShapedRow],
    lookup_keys: &mut Vec<String>,
    display_names: &mut Vec<String>,
    column_types: &mut Vec<DdlColType>,
) {
    let declared = schema.columns.get(side.columns.clone()).unwrap_or(&[]);
    let qualifier = side.qualifier.as_deref();
    if side.closed {
        let mut covered: HashSet<Cow<'_, str>> = HashSet::new();
        for column in declared {
            let lookup = column.lookup_key.as_str();
            covered.insert(Cow::Borrowed(lookup));
            covered.insert(Cow::Borrowed(lookup.rsplit('.').next().unwrap_or(lookup)));
            if let Some((prefix, _)) = lookup.rsplit_once('.') {
                covered.insert(Cow::Owned(format!("{prefix}.{}", column.display_name)));
            }
            covered.insert(Cow::Borrowed(column.display_name.as_str()));
            lookup_keys.push(column.lookup_key.clone());
            display_names.push(column.display_name.clone());
            column_types.push(column.ty);
        }
        if side.unlisted_keys {
            for row in rows {
                for key in row.keys() {
                    if !super::kernel::is_hidden_row_key(key)
                        && side_matches_key(qualifier, key)
                        && !covered.contains(key.as_str())
                        && !schema.star.computed_keys.contains(key)
                    {
                        covered.insert(Cow::Borrowed(key.as_str()));
                        lookup_keys.push(key.clone());
                        display_names.push(shown(side_display_name(qualifier, key)));
                        column_types.push(DdlColType::Text);
                    }
                }
            }
        }
        return;
    }

    let mut emitted_identity: Option<&str> = None;
    if let Some(q) = qualifier
        && let Some(id_key) = side.identity_key.as_deref()
        && derived.iter().any(|k| k == id_key)
        && !schema.star.computed_keys.iter().any(|k| k == id_key)
    {
        let ty = declared
            .iter()
            .find(|c| c.lookup_key == id_key)
            .map_or(DdlColType::Text, |c| c.ty);
        lookup_keys.push(id_key.to_string());
        display_names.push(shown(side_display_name(Some(q), id_key)));
        column_types.push(ty);
        emitted_identity = Some(id_key);
    }
    for key in derived {
        if emitted_identity == Some(key.as_str()) {
            continue;
        }
        if side_matches_key(qualifier, key) && !schema.star.computed_keys.contains(key) {
            let ty = declared
                .iter()
                .find(|c| c.lookup_key == *key)
                .map_or(DdlColType::Text, |c| c.ty);
            lookup_keys.push(key.clone());
            display_names.push(shown(side_display_name(qualifier, key)));
            column_types.push(ty);
        }
    }
}

fn side_matches_key(qualifier: Option<&str>, key: &str) -> bool {
    match qualifier {
        None => true,
        Some(q) => key.split_once('.').is_some_and(|(prefix, _)| prefix == q),
    }
}

fn side_display_name<'a>(qualifier: Option<&str>, key: &'a str) -> &'a str {
    match qualifier {
        None => key,
        Some(_) => key.split_once('.').map_or(key, |(_, col)| col),
    }
}

/// The column name a row key shows under. A nested body's computed entry
/// carries its value under an internal key, which shows as its alias.
fn shown(key: &str) -> String {
    crate::control::planner::computed_row_key::computed_display_name(key).into_owned()
}

#[cfg(test)]
#[path = "star_tests.rs"]
mod tests;
