// SPDX-License-Identifier: BUSL-1.1

//! The columns a `ProviderScan` tail keeps of each row, and their names.

use nodedb_query::msgpack_scan;
use nodedb_types::object_msgpack::{ObjectFormat, ObjectView};

use super::provider_scan::{bare_column, provider_decode_error};

/// The columns a tail keeps.
pub(super) struct RowProjection<'a> {
    /// The row keys to keep. `side.*` keeps every field of a join side.
    /// Empty keeps every key.
    pub names: &'a [String],
    /// The side qualifiers of the merged join body the rows come from.
    pub join_sides: &'a [String],
    /// The sides whose star is written under bare column names.
    pub bare_sides: &'a [String],
}

/// Project a single msgpack map row, keeping only the named columns.
///
/// Returns a new msgpack map containing only the fields whose name appears in
/// `projection`, preserving the original msgpack value bytes verbatim (no
/// decode). If a projection column is not present in the row it is silently
/// omitted. If `projection` is empty this function must not be called (the
/// caller is expected to skip projection for the empty case).
///
/// A row key matches a projection entry outright or once its table qualifier is
/// dropped — a join body emits one merged document per row whose columns keep
/// their `alias.column` prefix, so an exact-only match would project every
/// merged row down to nothing. This mirrors the qualified-then-bare lookup the
/// response shaper performs on the same rows.
///
/// A name qualified by one of `join_sides` is a column of that side only. When
/// the row lacks it, an outer join found no match, and it is written as NULL:
/// the bare name belongs to the other side.
pub(super) fn project_row_by_names(row: &[u8], kept: &RowProjection<'_>) -> crate::Result<Vec<u8>> {
    let RowProjection {
        names: projection,
        join_sides,
        bare_sides,
    } = *kept;
    let view = ObjectView::new(row).map_err(provider_decode_error)?;
    let fields: Vec<(&str, &[u8])> = view
        .fields()
        .map(|field| {
            let (key, value) = field.map_err(provider_decode_error)?;
            view.decode_value(value).map_err(provider_decode_error)?;
            Ok((key, value))
        })
        .collect::<crate::Result<Vec<_>>>()?;
    let mut entries = Vec::new();
    for (key, value) in &fields {
        let keep = projection.iter().any(|p| {
            if p == key || qualified_star_keeps(p, key) {
                return true;
            }
            let p_bare = bare_column(p);
            if p_bare == *key {
                // Keep the bare left-wins key when the requested name is
                // alias-qualified (e.g. `t.id`) and no exact `t.id` exists.
                return !names_join_side(p, join_sides) && !fields.iter().any(|(k, _)| k == p);
            }
            // Legacy fallback when the caller did not run `with_bare_names`:
            // bare projection `payload` matches `a.payload` if no bare key
            // `payload` is present in the row.
            p == bare_column(key) && !fields.iter().any(|(k, _)| k == p)
        });
        if keep {
            entries.push((bare_side_key(key, projection, bare_sides), *value));
        }
    }
    let null = match view.format() {
        ObjectFormat::Native => {
            zerompk::to_msgpack_vec(&nodedb_types::Value::Null).map_err(provider_decode_error)?
        }
        ObjectFormat::Plain => vec![0xc0],
    };
    for name in projection {
        if names_join_side(name, join_sides) && !entries.iter().any(|(key, _)| key == name) {
            entries.push((name, &null));
        }
    }
    let mut bytes = Vec::with_capacity(row.len());
    if view.format() == ObjectFormat::Native {
        bytes.extend_from_slice(&[0x92, 7]);
    }
    msgpack_scan::write_map_header(&mut bytes, entries.len());
    for (key, value) in entries {
        msgpack_scan::write_str(&mut bytes, key);
        bytes.extend_from_slice(value);
    }
    Ok(bytes)
}

/// The key a kept field `key` is written under. The star of a side in
/// `bare_sides` drops the qualifier, unless the list names the field itself.
fn bare_side_key<'k>(key: &'k str, projection: &[String], bare_sides: &[String]) -> &'k str {
    match key.split_once('.') {
        Some((side, column))
            if bare_sides.iter().any(|bare| bare == side)
                && !projection.iter().any(|name| name == key) =>
        {
            column
        }
        _ => key,
    }
}

/// Whether the projection name `name`, a qualified star `q.*`, keeps the row
/// key `key`: a key under the qualifier `q`.
fn qualified_star_keeps(name: &str, key: &str) -> bool {
    name.strip_suffix(".*").is_some_and(|qualifier| {
        key.strip_prefix(qualifier)
            .is_some_and(|rest| rest.starts_with('.'))
    })
}

/// Whether `name` is `side.column` for one of `join_sides`.
fn names_join_side(name: &str, join_sides: &[String]) -> bool {
    name.rsplit_once('.').is_some_and(|(qualifier, column)| {
        column != "*" && join_sides.iter().any(|side| side == qualifier)
    })
}
