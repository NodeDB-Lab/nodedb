// SPDX-License-Identifier: BUSL-1.1

//! Positional re-keying for merged join rows of a derived join input.
//!
//! An open-schema derived table `q` over a join (`SELECT * FROM t JOIN r`)
//! cannot list its star at plan time, so its rows carry inner qualifiers
//! (`t.id`, `t.g`, `r.id`, `r.rg`). When `q` becomes an embedded join input:
//!
//! - A column name that one field holds across the whole result set becomes
//!   bare `column`, so the outer join's `q.g` finds it directly.
//! - Fields that share a name, of two sides or of one side that is itself a
//!   join, take an internal key each. This keeps every value and the planner's
//!   `42702` refusal on ambiguous references. See [`side_names`].
//! - Fields are emitted in `sides` order (first relation, then second).
//! - Inner qualifiers vanish so an outer `CROSS JOIN t` never sees inner `t.*`.
//! - Every internal key records a `GatheredSource::Renamed` entry for both
//!   the internal key and its shown name against each source collection so
//!   redaction masks the value under either lookup.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::io::{BufReader, BufWriter, Read, Write};
use std::path::Path;

use nodedb_physical::physical_plan::{GatheredSource, RenamedColumn};
use nodedb_query::msgpack_scan;
use nodedb_types::object_msgpack::{ObjectFormat, ObjectView};

use super::join_sides::SideOrigins;
use crate::control::planner::computed_row_key::computed_display_name;
use crate::control::planner::row_keys::{SideName, match_side_prefix, side_names};

/// Add every key of `row` to `keys`.
fn collect_row_keys(row: &[u8], keys: &mut BTreeSet<String>) -> crate::Result<()> {
    if row.is_empty() {
        return Ok(());
    }
    let view = ObjectView::new(row).map_err(|e| crate::Error::Internal {
        detail: format!("rekey_merged_join: invalid object row: {e}"),
    })?;
    for field in view.fields() {
        let (key, _) = field.map_err(|e| crate::Error::Internal {
            detail: format!("rekey_merged_join: invalid field: {e}"),
        })?;
        if !keys.contains(key) {
            keys.insert(key.to_owned());
        }
    }
    Ok(())
}

/// Re-key one merged join row by `names`, its fields in the order of the
/// `sides` sides.
fn rekey_row(
    row: &[u8],
    sides: usize,
    names: &HashMap<String, SideName>,
) -> crate::Result<Vec<u8>> {
    if sides == 0 || row.is_empty() {
        return Ok(row.to_vec());
    }
    let view = ObjectView::new(row).map_err(|e| crate::Error::Internal {
        detail: format!("rekey_merged_join_row: invalid object row: {e}"),
    })?;
    let mut buckets: Vec<Vec<(&str, &[u8])>> = (0..=sides).map(|_| Vec::new()).collect();
    for field in view.fields() {
        let (key, value) = field.map_err(|e| crate::Error::Internal {
            detail: format!("rekey_merged_join_row: invalid field: {e}"),
        })?;
        view.decode_value(value)
            .map_err(|e| crate::Error::Internal {
                detail: format!("rekey_merged_join_row: invalid field value: {e}"),
            })?;
        match names.get(key) {
            Some(name) => buckets[name.side].push((name.key.as_str(), value)),
            None => buckets[sides].push((key, value)),
        }
    }
    let total: usize = buckets.iter().map(Vec::len).sum();
    let mut out = Vec::with_capacity(row.len() + total * 4);
    if view.format() == ObjectFormat::Native {
        out.extend_from_slice(&[0x92, 7]);
    }
    msgpack_scan::write_map_header(&mut out, total);
    for (key, value) in buckets.iter().flatten() {
        msgpack_scan::write_str(&mut out, key);
        out.extend_from_slice(value);
    }
    Ok(out)
}

/// The new keys of a renamed column that the rows held under `output`.
///
/// A recorded name can show the column while the rows hold an internal key of
/// it. Every field of that side with the same shown name then counts, so no
/// value escapes redaction.
fn renamed_outputs(
    output: &str,
    names: &HashMap<String, SideName>,
    sides: &[String],
) -> Vec<String> {
    if let Some(name) = names.get(output) {
        return vec![name.key.clone()];
    }
    let Some((side, column)) = match_side_prefix(output, sides) else {
        return vec![output.to_string()];
    };
    let shown = computed_display_name(column);
    let mut keys: Vec<String> = names
        .values()
        .filter(|name| name.side == side && name.shown == shown)
        .map(|name| name.key.clone())
        .collect();
    if keys.is_empty() {
        keys.push(shown.into_owned());
    }
    keys.sort();
    keys
}

/// Update every existing `GatheredSource::Renamed` entry to follow `names`,
/// then append `Renamed` entries for every new key against its side's
/// collection (or every collection when the side is a nested body with no
/// single known collection).
fn record_rekeyed_sources(
    sources: &mut Vec<GatheredSource>,
    names: &HashMap<String, SideName>,
    sides: &[String],
    origins: &SideOrigins,
) {
    let present = std::mem::take(sources);
    for source in present {
        let GatheredSource::Renamed(renamed) = source else {
            sources.push(source);
            continue;
        };
        for output in renamed_outputs(&renamed.output, names, sides) {
            sources.push(GatheredSource::Renamed(RenamedColumn {
                output,
                ..renamed.clone()
            }));
        }
    }
    if origins.masked || names.is_empty() {
        return;
    }
    let all_collections: Vec<String> = sources
        .iter()
        .filter_map(|source| match source {
            GatheredSource::Collection(coll) => Some(coll.clone()),
            _ => None,
        })
        .collect();
    let mut add = |output: &str, collection: &str, column: &str| {
        let entry = GatheredSource::Renamed(RenamedColumn {
            output: output.to_string(),
            collection: collection.to_string(),
            column: column.to_string(),
        });
        if !sources.contains(&entry) {
            sources.push(entry);
        }
    };
    let ordered: BTreeMap<&String, &SideName> = names.iter().collect();
    for name in ordered.into_values() {
        let known = sides
            .get(name.side)
            .and_then(|side| origins.collections.get(side));
        let targets: &[String] = match known {
            Some(coll) => std::slice::from_ref(coll),
            None => &all_collections,
        };
        for collection in targets {
            add(&name.key, collection, &name.shown);
            if name.shared && known.is_none() {
                add(&name.shown, collection, &name.shown);
            }
        }
    }
}

/// Extract `MergedJoin(sides)` qualifiers when a gathered plan joins two or
/// more sides.
fn merged_sides(sources: &[GatheredSource]) -> Option<Vec<String>> {
    sources.iter().find_map(|source| match source {
        GatheredSource::MergedJoin(sides) if sides.len() >= 2 => Some(sides.clone()),
        _ => None,
    })
}

/// Re-key an inline flat msgpack row array in place when `sources` carries a
/// `MergedJoin` with two or more sides, recording `RenamedColumn` entries.
pub(in crate::control::server::exchange::resolve) fn rekey_inline_if_merged(
    rows: Vec<u8>,
    sources: &mut Vec<GatheredSource>,
    origins: &SideOrigins,
) -> crate::Result<Vec<u8>> {
    let Some(sides) = merged_sides(sources) else {
        return Ok(rows);
    };
    if rows.is_empty() {
        return Ok(rows);
    }
    let mut keys = BTreeSet::new();
    let mut raw_rows: Vec<Vec<u8>> = Vec::new();
    crate::data::executor::response_codec::for_each_flat_row_in_context(
        &rows,
        crate::data::executor::response_codec::RowContext::Flat,
        |row| {
            collect_row_keys(row, &mut keys)?;
            raw_rows.push(row.to_vec());
            Ok(())
        },
    )?;
    let names = side_names(keys.iter().map(String::as_str), &sides);
    let mut rekeyed = Vec::with_capacity(raw_rows.len());
    for row in &raw_rows {
        rekeyed.push(rekey_row(row, sides.len(), &names)?);
    }
    record_rekeyed_sources(sources, &names, &sides, origins);
    let mut out = Vec::with_capacity(rows.len() + rekeyed.len() * 8);
    msgpack_scan::write_array_header(&mut out, rekeyed.len());
    for row in &rekeyed {
        out.extend_from_slice(row);
    }
    Ok(out)
}

/// Re-key a framed `[u32 LE len][row-bytes]` spill file when `sources` carries
/// a `MergedJoin` with two or more sides: pass 1 collects whole-result owner
/// counts in memory (column names only), pass 2 rewrites atomically.
pub(in crate::control::server::exchange::resolve) fn rekey_spill_if_merged(
    path: &Path,
    sources: &mut Vec<GatheredSource>,
    origins: &SideOrigins,
) -> crate::Result<()> {
    let Some(sides) = merged_sides(sources) else {
        return Ok(());
    };
    let mut keys = BTreeSet::new();
    {
        let mut reader = BufReader::new(std::fs::File::open(path).map_err(crate::Error::Io)?);
        let mut len_buf = [0u8; 4];
        loop {
            match reader.read_exact(&mut len_buf[..1]) {
                Ok(()) => {}
                Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => break,
                Err(e) => return Err(crate::Error::Io(e)),
            }
            reader
                .read_exact(&mut len_buf[1..])
                .map_err(crate::Error::Io)?;
            let len = u32::from_le_bytes(len_buf) as usize;
            let mut row = vec![0u8; len];
            reader.read_exact(&mut row).map_err(crate::Error::Io)?;
            collect_row_keys(&row, &mut keys)?;
        }
    }
    let tmp = path.with_extension("rekey.tmp");
    let names = side_names(keys.iter().map(String::as_str), &sides);
    let res = (|| -> crate::Result<()> {
        let mut reader = BufReader::new(std::fs::File::open(path).map_err(crate::Error::Io)?);
        let mut writer = BufWriter::new(std::fs::File::create(&tmp).map_err(crate::Error::Io)?);
        let mut len_buf = [0u8; 4];
        loop {
            match reader.read_exact(&mut len_buf[..1]) {
                Ok(()) => {}
                Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => break,
                Err(e) => return Err(crate::Error::Io(e)),
            }
            reader
                .read_exact(&mut len_buf[1..])
                .map_err(crate::Error::Io)?;
            let len = u32::from_le_bytes(len_buf) as usize;
            let mut row = vec![0u8; len];
            reader.read_exact(&mut row).map_err(crate::Error::Io)?;
            let next = rekey_row(&row, sides.len(), &names)?;
            let next_len = u32::try_from(next.len()).map_err(|_| crate::Error::Internal {
                detail: "rekey_merged_join_spill: re-keyed row exceeds u32 length".into(),
            })?;
            writer
                .write_all(&next_len.to_le_bytes())
                .map_err(crate::Error::Io)?;
            writer.write_all(&next).map_err(crate::Error::Io)?;
        }
        writer.flush().map_err(crate::Error::Io)?;
        Ok(())
    })();
    if let Err(err) = res {
        let _ = std::fs::remove_file(&tmp);
        return Err(err);
    }
    std::fs::rename(&tmp, path).map_err(crate::Error::Io)?;
    record_rekeyed_sources(sources, &names, &sides, origins);
    Ok(())
}

#[cfg(test)]
#[path = "rekey_merged_tests.rs"]
mod tests;
