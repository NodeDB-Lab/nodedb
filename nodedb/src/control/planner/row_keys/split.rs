// SPDX-License-Identifier: BUSL-1.1

//! Splitting the key of a merged join row into its side and its column.

use std::collections::{BTreeMap, BTreeSet, HashMap};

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

/// The name one field of a merged join row takes.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct SideName {
    /// The position of the side that holds the field.
    pub side: usize,
    /// The new key of the field.
    pub key: String,
    /// The column name a client reads.
    pub shown: String,
    /// Whether another field of the result has the same column name.
    pub shared: bool,
}

/// The new name of each field of merged join rows, by its present key. `keys`
/// are the keys of the whole result, because one row can lack a field.
///
/// A column name that one field has becomes the key. Fields that share a name
/// take an internal key each, so none takes the value of another. A side that
/// is itself a join holds such a name more than once, so the number in the key
/// counts the relations behind the sides, in their order, and not the sides.
pub(crate) fn side_names<'k>(
    keys: impl IntoIterator<Item = &'k str>,
    sides: &[String],
) -> HashMap<String, SideName> {
    let fields: BTreeMap<&str, (usize, &str, String)> = keys
        .into_iter()
        .filter_map(|key| {
            let (side, column) = match_side_prefix(key, sides)?;
            let shown = computed_display_name(column).into_owned();
            Some((key, (side, column, shown)))
        })
        .collect();
    let mut holders: HashMap<&str, usize> = HashMap::new();
    let mut relations = BTreeSet::new();
    for (side, column, shown) in fields.values() {
        *holders.entry(shown).or_default() += 1;
        relations.insert(relation_of(*side, column, shown));
    }
    let numbers: HashMap<_, _> = relations.into_iter().zip(0usize..).collect();
    fields
        .iter()
        .map(|(key, (side, column, shown))| {
            let shared = holders.get(shown.as_str()).is_some_and(|count| *count > 1);
            let number = numbers.get(&relation_of(*side, column, shown));
            let name = SideName {
                side: *side,
                key: match number {
                    Some(number) if shared => relation_row_key(*number, shown),
                    _ => shown.clone(),
                },
                shown: shown.clone(),
                shared,
            };
            ((*key).to_string(), name)
        })
        .collect()
}

/// The relation behind `side` that `column` belongs to: the number in its
/// internal key, then the text before its shown name.
fn relation_of<'k>(side: usize, column: &'k str, shown: &str) -> (usize, usize, &'k str) {
    let mark = column.strip_suffix(shown).unwrap_or(column);
    let digits: String = mark
        .chars()
        .skip_while(|c| !c.is_ascii_digit())
        .take_while(char::is_ascii_digit)
        .collect();
    (side, digits.parse().unwrap_or(0), mark)
}

/// Name the fields of merged join rows by their columns, as the reader of a
/// named relation reads them. See [`side_names`].
pub(crate) fn rekey_rows(
    rows: Vec<BTreeMap<String, Value>>,
    sides: &[String],
) -> Vec<BTreeMap<String, Value>> {
    let keys = rows.iter().flat_map(BTreeMap::keys).map(String::as_str);
    let names = side_names(keys, sides);
    rows.into_iter()
        .map(|row| {
            row.into_iter()
                .map(|(key, value)| match names.get(&key) {
                    Some(name) => (name.key.clone(), value),
                    None => (key, value),
                })
                .collect()
        })
        .collect()
}
