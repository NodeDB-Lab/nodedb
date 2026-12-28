// SPDX-License-Identifier: BUSL-1.1

//! The output columns of a projection that holds a `*`.
//!
//! Each function returns the lookup key and the display name of every output
//! column, in order. A named entry keeps its SELECT-list place. Each `*`
//! fills the place its span marks.

use std::borrow::Cow;
use std::collections::HashSet;

use super::super::schema::OutputSchema;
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
            let declared_span = schema.columns.get(span.columns.clone()).unwrap_or(&[]);
            for key in &derived {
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

/// The column name a row key shows under. A nested body's computed entry
/// carries its value under an internal key, which shows as its alias.
fn shown(key: &str) -> String {
    crate::control::planner::computed_row_key::computed_display_name(key).into_owned()
}

#[cfg(test)]
#[path = "star_tests.rs"]
mod tests;
