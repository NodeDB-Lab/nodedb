// SPDX-License-Identifier: BUSL-1.1

//! Per-side star helpers for extended-protocol `Describe` over open-schema joins.

use std::collections::HashMap;

use pgwire::api::results::FieldInfo;

use crate::control::planner::computed_row_key::computed_display_name;
use crate::control::server::response_shape::schema::{OutputColumn, OutputSchema};
use crate::control::server::response_shape::star_layout::{StarReach, StarSpan, StarSpanSide};
use crate::control::server::response_shape::types::DdlColType;

use super::open_star_probe::is_hidden_star_key;
use super::statement::ResultColumn;

/// Map probed `FieldInfo` entries covering one `*` span back to the row lookup
/// keys they read from joined or single-table rows.
pub(super) fn star_field_lookup_keys(
    star_fields: &[FieldInfo],
    schema: &OutputSchema,
    span: &StarSpan,
) -> Vec<String> {
    if span.sides.len() > 1 {
        let leading_closed: Vec<&OutputColumn> = span
            .sides
            .iter()
            .take_while(|s| s.closed)
            .flat_map(|s| &schema.columns[s.columns.clone()])
            .collect();
        let trailing_closed: Vec<&OutputColumn> = span
            .sides
            .iter()
            .rev()
            .take_while(|s| s.closed)
            .collect::<Vec<_>>()
            .into_iter()
            .rev()
            .flat_map(|s| &schema.columns[s.columns.clone()])
            .collect();
        let open_sides: Vec<&StarSpanSide> = span.sides.iter().filter(|s| !s.closed).collect();
        let lead_len = leading_closed.len();
        let trail_len = trailing_closed.len();
        if open_sides.len() == 1 && star_fields.len() >= lead_len + trail_len {
            let trail_start = star_fields.len() - trail_len;
            let open_q = open_sides[0].qualifier.as_deref();
            return star_fields
                .iter()
                .enumerate()
                .map(|(i, f)| {
                    if i < lead_len {
                        leading_closed[i].lookup_key.clone()
                    } else if i >= trail_start {
                        trailing_closed[i - trail_start].lookup_key.clone()
                    } else if let Some(q) = open_q {
                        format!("{q}.{}", f.name())
                    } else {
                        f.name().to_owned()
                    }
                })
                .collect();
        }
    }
    let declared_span = schema.columns.get(span.columns.clone()).unwrap_or(&[]);
    let single_qualifier = match &span.reach {
        StarReach::Sides(qs) if qs.len() == 1 => Some(qs[0].as_str()),
        _ => None,
    };
    star_fields
        .iter()
        .map(|field| {
            if let Some(col) = declared_span
                .iter()
                .find(|c| c.display_name == field.name())
            {
                col.lookup_key.clone()
            } else if let Some(q) = single_qualifier {
                format!("{q}.{}", field.name())
            } else {
                field.name().to_owned()
            }
        })
        .collect()
}

/// Expand one span's per-side layout from `ordered_keys`, preserving declared
/// order on closed sides and identity-first byte order on open sides.
pub(super) fn expand_span_sides_from_ordered_keys(
    schema: &OutputSchema,
    span: &StarSpan,
    ordered_keys: &[String],
    discovered_types: &HashMap<String, DdlColType>,
    out: &mut Vec<ResultColumn>,
) {
    for (index, side) in span.sides.iter().enumerate() {
        let declared = schema.columns.get(side.columns.clone()).unwrap_or(&[]);
        if side.closed {
            for col in declared {
                out.push(ResultColumn::from(col));
            }
            continue;
        }
        let q = side.qualifier.as_deref();
        let matches = |k: &str| match q {
            None => true,
            Some(p) => k.split_once('.').is_some_and(|(pref, _)| pref == p),
        };
        let qualified = q.is_some();
        let mut emitted_id: Option<&str> = None;
        if let Some(id_key) = side.identity_key.as_deref().filter(|_| q.is_some())
            && ordered_keys.iter().any(|k| k == id_key)
            && !schema.star.computed_keys.iter().any(|k| k == id_key)
        {
            let ty = declared
                .iter()
                .find(|c| c.lookup_key == id_key)
                .map(|c| c.ty)
                .or_else(|| discovered_types.get(id_key).copied())
                .unwrap_or(DdlColType::Text);
            out.push(ResultColumn {
                name: computed_display_name(display_key(id_key, qualified)).into_owned(),
                lookup_key: id_key.to_string(),
                ty,
            });
            emitted_id = Some(id_key);
        }
        for key in ordered_keys {
            if emitted_id == Some(key.as_str()) || is_hidden_star_key(key) {
                continue;
            }
            if matches(key) && !schema.star.computed_keys.contains(key) {
                let ty = declared
                    .iter()
                    .find(|c| c.lookup_key == *key)
                    .map(|c| c.ty)
                    .or_else(|| discovered_types.get(key).copied())
                    .unwrap_or(DdlColType::Text);
                out.push(ResultColumn {
                    name: computed_display_name(display_key(key, qualified)).into_owned(),
                    lookup_key: key.clone(),
                    ty,
                });
            }
        }
        if !span.shows_fields_of_no_side(index) {
            continue;
        }
        for key in ordered_keys {
            if !is_hidden_star_key(key)
                && span.names_no_side(key)
                && !schema.star.computed_keys.contains(key)
            {
                out.push(ResultColumn {
                    name: computed_display_name(key).into_owned(),
                    lookup_key: key.clone(),
                    ty: discovered_types
                        .get(key)
                        .copied()
                        .unwrap_or(DdlColType::Text),
                });
            }
        }
    }
}

/// The name a star shows for row key `key`: its column part under a
/// `qualified` side, else the key itself.
fn display_key(key: &str, qualified: bool) -> &str {
    match key.split_once('.') {
        Some((_, column)) if qualified => column,
        _ => key,
    }
}
