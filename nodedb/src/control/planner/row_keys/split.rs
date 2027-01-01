// SPDX-License-Identifier: BUSL-1.1

//! Splitting the key of a merged join row into its side and its column.

use std::collections::{BTreeMap, HashMap};

use nodedb_query::expr::relation_row_key;
use nodedb_types::Value;

use crate::control::planner::computed_row_key::computed_display_name;

/// Match the longest side qualifier prefix in `sides` against `key`.
///
/// Using longest prefix instead of `split_once('.')` preserves field names
/// that contain dots (e.g. `t.a.b` -> side `t`, column `a.b`) and nested
/// qualifiers (e.g. `d.t.g` with side `d.t` -> side `d.t`, column `g`).
pub(crate) fn match_side_prefix<'a>(key: &'a str, sides: &[String]) -> Option<(usize, &'a str)> {
    let mut best: Option<(usize, usize, &'a str)> = None;
    for (idx, side) in sides.iter().enumerate() {
        if let Some(rest) = key.strip_prefix(side.as_str())
            && let Some(column) = rest.strip_prefix('.')
            && !column.is_empty()
        {
            let is_longer = best.is_none_or(|(_, best_len, _)| side.len() > best_len);
            if is_longer {
                best = Some((idx, side.len(), column));
            }
        }
    }
    best.map(|(idx, _, column)| (idx, column))
}

/// Name the fields of merged join rows by their columns, as the reader of a
/// named relation reads them.
///
/// A column that one side holds takes its bare name. A column that two sides
/// hold takes an internal key for each side, so no reader takes the value of
/// one side for the other. The whole result decides, not a single row.
pub(crate) fn rekey_rows(
    rows: Vec<BTreeMap<String, Value>>,
    sides: &[String],
) -> Vec<BTreeMap<String, Value>> {
    let mut owners: HashMap<String, Option<usize>> = HashMap::new();
    for key in rows.iter().flat_map(BTreeMap::keys) {
        if let Some((side, column)) = match_side_prefix(key, sides) {
            owners
                .entry(computed_display_name(column).into_owned())
                .and_modify(|owner| {
                    if *owner != Some(side) {
                        *owner = None;
                    }
                })
                .or_insert(Some(side));
        }
    }
    rows.into_iter()
        .map(|row| {
            row.into_iter()
                .map(|(key, value)| {
                    let Some((side, column)) = match_side_prefix(&key, sides) else {
                        return (key, value);
                    };
                    let shown = computed_display_name(column).into_owned();
                    match owners.get(&shown) {
                        Some(None) => (relation_row_key(side, &shown), value),
                        Some(Some(_)) | None => (shown, value),
                    }
                })
                .collect()
        })
        .collect()
}
