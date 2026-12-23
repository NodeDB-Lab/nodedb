// SPDX-License-Identifier: BUSL-1.1

//! Renaming the columns of a MessagePack result-row array.
//!
//! An aggregate keys each GROUP BY value by its internal row name: the bare
//! column, or `group_{index}` for a computed key. HAVING and ORDER BY read
//! those names. Once the rows are final, an aliased key takes its SELECT-list
//! name, so a derived table or an outer query reads it by that name.

use nodedb_physical::physical_plan::{AggregateSpec, GroupKeySpec};
use nodedb_sql::planner::agg_naming::{
    aggregate_final_name, aggregate_select_name, group_key_final_names,
};
use nodedb_types::{ObjectFormat, ObjectView};

/// The tag of a native object `[7, {field: tagged value}]`, as a positive fixint.
const NATIVE_OBJECT_TAG: u8 = 0x07;

/// The `(row name, alias)` pairs that give each aliased GROUP BY key its
/// SELECT-list name, and each aggregate held under its own key its alias.
///
/// `aliases` is parallel to `group_by`. A missing entry, a `None` entry, or
/// an alias equal to the row name renames nothing. An alias another cell of
/// the row already ends under (an aggregate, a kept key, an earlier renamed
/// key) renames nothing either, so a row never holds two cells under one key.
/// The response schema reads each key by the same rule.
pub fn group_key_renames(
    group_by: &[GroupKeySpec],
    aliases: &[Option<String>],
    aggregates: &[AggregateSpec],
) -> Vec<(String, String)> {
    let row_names: Vec<String> = group_by
        .iter()
        .map(|spec| spec.output_name.clone())
        .collect();
    let held: Vec<&str> = aggregates
        .iter()
        .map(|agg| agg.user_alias.as_deref().unwrap_or(&agg.alias))
        .collect();
    let aggregate_names: Vec<&str> = held
        .iter()
        .map(|key| aggregate_select_name(key, &row_names))
        .collect();
    let key_names = group_key_final_names(&row_names, aliases, &aggregate_names);
    let restored: Vec<(String, String)> = held
        .iter()
        .zip(&aggregate_names)
        .map(|(key, alias)| {
            let target = aggregate_final_name(alias, &row_names, &key_names);
            (key.to_string(), target)
        })
        .filter(|(key, target)| key != target)
        .collect();
    key_names
        .into_iter()
        .zip(row_names)
        .filter(|(target, row)| target != row)
        .map(|(target, row)| (row, target))
        .chain(restored)
        .collect()
}

/// `payload`, a MessagePack array of row objects, with every `from` key of
/// each row renamed to its `to`.
///
/// Each row is a plain map or a native object `[7, {field: tagged value}]`.
/// A renamed row keeps its own encoding and its field bytes unchanged. An
/// empty `renames` returns the payload unchanged. A payload that is not an
/// array of row objects is an error: an aggregate result always is one.
pub fn rename_row_keys(payload: &[u8], renames: &[(String, String)]) -> crate::Result<Vec<u8>> {
    if renames.is_empty() {
        return Ok(payload.to_vec());
    }
    let (count, mut pos) =
        nodedb_query::msgpack_scan::array_header(payload, 0).ok_or_else(|| {
            crate::Error::Codec {
                detail: "aggregate result rename: the result is not an array of rows".into(),
            }
        })?;
    let mut renamed = Vec::with_capacity(payload.len());
    nodedb_query::msgpack_scan::write_array_header(&mut renamed, count);
    for index in 0..count {
        let row = nodedb_types::msgpack_span::skip_value(payload, pos)
            .and_then(|end| payload.get(pos..end).map(|row| (row, end)));
        let Some((row, end)) = row else {
            return Err(crate::Error::Codec {
                detail: format!("aggregate result rename: row {index} is truncated"),
            });
        };
        let view = ObjectView::new(row).map_err(|e| crate::Error::Codec {
            detail: format!("aggregate result rename: row {index} is not an object: {e}"),
        })?;
        write_renamed_row(&mut renamed, view, renames).map_err(|e| crate::Error::Codec {
            detail: format!("aggregate result rename: row {index}: {e}"),
        })?;
        pos = end;
    }
    if pos != payload.len() {
        return Err(crate::Error::Codec {
            detail: "aggregate result rename: bytes follow the row array".into(),
        });
    }
    Ok(renamed)
}

/// Append `view` to `out` in its own encoding, with each renamed key replaced.
fn write_renamed_row(
    out: &mut Vec<u8>,
    view: ObjectView<'_>,
    renames: &[(String, String)],
) -> nodedb_types::MsgpackResult<()> {
    let fields = view
        .fields()
        .collect::<nodedb_types::MsgpackResult<Vec<_>>>()?;
    if view.format() == ObjectFormat::Native {
        nodedb_query::msgpack_scan::write_array_header(out, 2);
        out.push(NATIVE_OBJECT_TAG);
    }
    nodedb_query::msgpack_scan::write_map_header(out, fields.len());
    for (key, bytes) in fields {
        let key = renames
            .iter()
            .find(|(from, _)| from == key)
            .map_or(key, |(_, to)| to.as_str());
        nodedb_query::msgpack_scan::write_str(out, key);
        out.extend_from_slice(bytes);
    }
    Ok(())
}

#[cfg(test)]
#[path = "row_rename_tests.rs"]
mod tests;
