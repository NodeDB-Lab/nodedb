// SPDX-License-Identifier: BUSL-1.1

//! Positional re-keying for merged join rows of a derived join input.
//!
//! An open-schema derived table `q` over a join (`SELECT * FROM t JOIN r`)
//! cannot list its star at plan time, so its rows carry inner qualifiers
//! (`t.id`, `t.g`, `r.id`, `r.rg`). When `q` becomes an embedded join input:
//!
//! - A column owned by exactly one inner side across the whole result set
//!   becomes bare `column`, so the outer join's `q.g` finds it directly.
//! - A column owned by two or more inner sides across the whole result set
//!   becomes `\0{side_index}:{column}`, keeping both values distinct and
//!   preserving the planner's `42702` refusal on ambiguous references.
//! - Fields are emitted in `sides` order (first relation, then second).
//! - Inner qualifiers vanish so an outer `CROSS JOIN t` never sees inner `t.*`.
//! - Every internal key records a `GatheredSource::Renamed` entry for both
//!   the internal key and its shown name against each source collection so
//!   redaction masks the value under either lookup.

use std::collections::{HashMap, HashSet};
use std::io::{BufReader, BufWriter, Read, Write};
use std::path::Path;

use nodedb_physical::physical_plan::{GatheredSource, RenamedColumn};
use nodedb_query::expr::COMPUTED_KEY_MARK;
use nodedb_query::msgpack_scan;
use nodedb_types::object_msgpack::{ObjectFormat, ObjectView};

/// Sentinel owner marking a column seen on two or more distinct sides.
const MULTI_OWNER: usize = usize::MAX;

/// Match the longest side qualifier prefix in `sides` against `key`.
///
/// Using longest prefix instead of `split_once('.')` preserves field names
/// that contain dots (e.g. `t.a.b` -> side `t`, column `a.b`) and nested
/// qualifiers (e.g. `d.t.g` with side `d.t` -> side `d.t`, column `g`).
fn match_side_prefix<'a>(key: &'a str, sides: &[String]) -> Option<(usize, &'a str)> {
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

fn record_owners_from_row(
    row: &[u8],
    sides: &[String],
    owners: &mut HashMap<String, usize>,
) -> crate::Result<()> {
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
        if let Some((idx, column)) = match_side_prefix(key, sides) {
            let shown = crate::control::planner::computed_row_key::computed_display_name(column);
            owners
                .entry(shown.into_owned())
                .and_modify(|owner| {
                    if *owner != idx {
                        *owner = MULTI_OWNER;
                    }
                })
                .or_insert(idx);
        }
    }
    Ok(())
}

/// Re-key one merged join row in `sides` order using whole-result `owners`.
///
/// Single-owner columns take their bare name; multi-owner columns take
/// `\u{0}{side_index}:{column}`. Records every `(side_idx, output, column)`
/// produced into `rekeyed_keys` and every `old_key -> new_key` mapping into
/// `key_map`.
fn rekey_row_with_owners(
    row: &[u8],
    sides: &[String],
    owners: &HashMap<String, usize>,
    rekeyed_keys: &mut HashSet<(usize, String, String, bool)>,
    key_map: &mut HashMap<String, String>,
) -> crate::Result<Vec<u8>> {
    if sides.is_empty() || row.is_empty() {
        return Ok(row.to_vec());
    }
    let view = ObjectView::new(row).map_err(|e| crate::Error::Internal {
        detail: format!("rekey_merged_join_row: invalid object row: {e}"),
    })?;
    let mut buckets: Vec<Vec<(String, &[u8])>> = (0..=sides.len()).map(|_| Vec::new()).collect();
    let other_bucket = sides.len();
    for field in view.fields() {
        let (key, value) = field.map_err(|e| crate::Error::Internal {
            detail: format!("rekey_merged_join_row: invalid field: {e}"),
        })?;
        view.decode_value(value)
            .map_err(|e| crate::Error::Internal {
                detail: format!("rekey_merged_join_row: invalid field value: {e}"),
            })?;
        if let Some((idx, column)) = match_side_prefix(key, sides) {
            let shown = crate::control::planner::computed_row_key::computed_display_name(column);
            let multi = owners.get(shown.as_ref()).copied() == Some(MULTI_OWNER);
            let output = if multi {
                let internal = format!("{COMPUTED_KEY_MARK}{idx}:{shown}");
                rekeyed_keys.insert((idx, internal.clone(), shown.into_owned(), true));
                internal
            } else {
                let bare = shown.into_owned();
                rekeyed_keys.insert((idx, bare.clone(), bare.clone(), false));
                bare
            };
            key_map
                .entry(key.to_owned())
                .or_insert_with(|| output.clone());
            buckets[idx].push((output, value));
        } else {
            buckets[other_bucket].push((key.to_owned(), value));
        }
    }
    let total: usize = buckets.iter().map(Vec::len).sum();
    let mut out = Vec::with_capacity(row.len() + total * 4);
    if view.format() == ObjectFormat::Native {
        out.extend_from_slice(&[0x92, 7]);
    }
    msgpack_scan::write_map_header(&mut out, total);
    for bucket in &buckets {
        for (key, value) in bucket {
            msgpack_scan::write_str(&mut out, key);
            out.extend_from_slice(value);
        }
    }
    Ok(out)
}

/// Update every existing `GatheredSource::Renamed` entry to follow the re-key
/// mapping, then append `Renamed` entries for every re-keyed key against its
/// side's collection (or every collection when the side is a nested body with
/// no single known collection).
fn record_rekeyed_sources(
    sources: &mut Vec<GatheredSource>,
    rekeyed_keys: &HashSet<(usize, String, String, bool)>,
    key_map: &HashMap<String, String>,
    sides: &[String],
    owners: &HashMap<String, usize>,
    side_collections: &HashMap<String, String>,
) {
    for source in sources.iter_mut() {
        let GatheredSource::Renamed(renamed) = source else {
            continue;
        };
        if let Some(mapped) = key_map.get(&renamed.output) {
            renamed.output.clone_from(mapped);
            continue;
        }
        if let Some((idx, column)) = match_side_prefix(&renamed.output, sides) {
            let shown = crate::control::planner::computed_row_key::computed_display_name(column);
            let multi = owners.get(shown.as_ref()).copied() == Some(MULTI_OWNER);
            renamed.output = if multi {
                format!("{COMPUTED_KEY_MARK}{idx}:{shown}")
            } else {
                shown.into_owned()
            };
        }
    }
    if rekeyed_keys.is_empty() {
        return;
    }
    let all_collections: Vec<String> = sources
        .iter()
        .filter_map(|source| match source {
            GatheredSource::Collection(coll) => Some(coll.clone()),
            _ => None,
        })
        .collect();
    for (idx, output_key, shown, multi) in rekeyed_keys {
        let known = sides.get(*idx).and_then(|s| side_collections.get(s));
        let targets: &[String] = match known {
            Some(coll) => std::slice::from_ref(coll),
            None => &all_collections,
        };
        for collection in targets {
            let entry = GatheredSource::Renamed(RenamedColumn {
                output: output_key.clone(),
                collection: collection.clone(),
                column: shown.clone(),
            });
            if !sources.contains(&entry) {
                sources.push(entry);
            }
            if *multi && known.is_none() {
                let shown_entry = GatheredSource::Renamed(RenamedColumn {
                    output: shown.clone(),
                    collection: collection.clone(),
                    column: shown.clone(),
                });
                if !sources.contains(&shown_entry) {
                    sources.push(shown_entry);
                }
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
    side_collections: &HashMap<String, String>,
) -> crate::Result<Vec<u8>> {
    let Some(sides) = merged_sides(sources) else {
        return Ok(rows);
    };
    if rows.is_empty() {
        return Ok(rows);
    }
    let mut owners = HashMap::new();
    let mut raw_rows: Vec<Vec<u8>> = Vec::new();
    crate::data::executor::response_codec::for_each_flat_row_in_context(
        &rows,
        crate::data::executor::response_codec::RowContext::Flat,
        |row| {
            record_owners_from_row(row, &sides, &mut owners)?;
            raw_rows.push(row.to_vec());
            Ok(())
        },
    )?;
    let mut rekeyed_keys = HashSet::new();
    let mut key_map = HashMap::new();
    let mut rekeyed = Vec::with_capacity(raw_rows.len());
    for row in &raw_rows {
        rekeyed.push(rekey_row_with_owners(
            row,
            &sides,
            &owners,
            &mut rekeyed_keys,
            &mut key_map,
        )?);
    }
    record_rekeyed_sources(
        sources,
        &rekeyed_keys,
        &key_map,
        &sides,
        &owners,
        side_collections,
    );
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
    side_collections: &HashMap<String, String>,
) -> crate::Result<()> {
    let Some(sides) = merged_sides(sources) else {
        return Ok(());
    };
    let mut owners = HashMap::new();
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
            record_owners_from_row(&row, &sides, &mut owners)?;
        }
    }
    let tmp = path.with_extension("rekey.tmp");
    let mut rekeyed_keys = HashSet::new();
    let mut key_map = HashMap::new();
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
            let next =
                rekey_row_with_owners(&row, &sides, &owners, &mut rekeyed_keys, &mut key_map)?;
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
    record_rekeyed_sources(
        sources,
        &rekeyed_keys,
        &key_map,
        &sides,
        &owners,
        side_collections,
    );
    Ok(())
}

#[cfg(test)]
#[path = "rekey_merged_tests.rs"]
mod tests;
