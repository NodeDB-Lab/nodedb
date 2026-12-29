// SPDX-License-Identifier: BUSL-1.1

//! Executor handler for `QueryOp::ProviderScan`.
//!
//! Decodes the pre-materialized msgpack row array, applies predicate
//! filtering, window functions + computed columns, sort, distinct
//! deduplication, offset, column projection, and limit — in that order —
//! then emits the resulting rows via `response_with_payload`. Windows and
//! computed columns run before sort so `ORDER BY` can name their aliases.
//! Sort runs before offset so `ORDER BY ... OFFSET n` skips the first `n`
//! rows of the sorted set, not the decoded set.

use nodedb_query::msgpack_scan;

use crate::bridge::envelope::{ErrorCode, Response};
use crate::bridge::scan_filter::ScanFilter;
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::provider_scan_compute::apply_windows_and_computed;
use crate::data::executor::handlers::sort_utils::sort_msgpack_rows;
use crate::data::executor::response_codec::encode_binary_rows;
use crate::data::executor::task::ExecutionTask;
use nodedb_types::object_msgpack::{ObjectFormat, ObjectView};

/// Parameters for [`CoreLoop::execute_provider_scan`].
pub(in crate::data::executor) struct ProviderScanParams<'a> {
    pub rows_bytes: &'a [u8],
    pub spill_path: Option<&'a str>,
    pub filters_bytes: &'a [u8],
    pub rls_filters_bytes: &'a [u8],
    pub projection: &'a [String],
    pub computed_columns_bytes: &'a [u8],
    pub window_functions_bytes: &'a [u8],
    pub sort_keys: &'a [nodedb_physical::physical_plan::SortKeySpec],
    pub limit: Option<usize>,
    pub offset: usize,
    pub distinct: bool,
    /// The side qualifiers of the merged join body the coordinator gathered
    /// these rows from (`GatheredSource::MergedJoin`), `None` for any other
    /// body. Gates left-wins `with_bare_names` expansion without sniffing row
    /// keys, and names the columns an unmatched row lacks.
    pub join_sides: Option<&'a [String]>,
}

impl CoreLoop {
    /// Execute a `ProviderScan` plan node.
    ///
    /// Processing order: decode rows → filter → windows + computed columns →
    /// sort → distinct → offset → project → limit → emit.
    pub(in crate::data::executor) fn execute_provider_scan(
        &mut self,
        task: &ExecutionTask,
        params: ProviderScanParams<'_>,
    ) -> Response {
        let crs = self.crs_context();
        let ProviderScanParams {
            rows_bytes,
            spill_path,
            filters_bytes,
            rls_filters_bytes,
            projection,
            computed_columns_bytes,
            window_functions_bytes,
            sort_keys,
            limit,
            offset,
            distinct,
            join_sides,
        } = params;
        let merged_join = join_sides.is_some();
        let join_sides = join_sides.unwrap_or_default();
        // ── 1. Decode the flat msgpack row array (or spilled frame file). ────
        // ProviderScan rows are flat column maps *by contract*: catalog and
        // constant results are produced flat, and a gathered storage side is
        // flattened at the Exchange-resolution boundary (`exchange::resolve`)
        // before it is embedded here. The relational-operator layer therefore
        // sees exactly one row shape — this handler never sniffs or unwraps a
        // `{id, data}` storage wrapper.
        let mut rows = match if let Some(path) = spill_path {
            let p = std::path::Path::new(path);
            let res = read_spilled_flat_rows(p, self.effective_scan_budget_bytes());
            let cleanup =
                crate::data::executor::handlers::spill::cleanup::remove_join_spill_file(p);
            self.spill_quota.release_file_lease(p);
            res.and_then(|rows| cleanup.map(|()| rows).map_err(crate::Error::from))
        } else {
            decode_flat_row_array(rows_bytes)
        } {
            Ok(rows) => rows,
            Err(error) => return self.response_error(task, error),
        };

        // ── 2. Filter (RLS fail-closed before user WHERE). ───────────────────
        if !rls_filters_bytes.is_empty() || !filters_bytes.is_empty() {
            let rls_predicates: Vec<ScanFilter> =
                match crate::bridge::scan_filter::decode_scan_filters(
                    rls_filters_bytes,
                    "ProviderScan RLS filter",
                ) {
                    Ok(f) => f,
                    Err(e) => return self.response_error(task, e),
                };
            let predicates: Vec<ScanFilter> = if filters_bytes.is_empty() {
                Vec::new()
            } else {
                match zerompk::from_msgpack(filters_bytes) {
                    Ok(f) => f,
                    Err(e) => {
                        return self.response_error(
                            task,
                            ErrorCode::Internal {
                                detail: format!("ProviderScan: malformed filter bytes: {e}"),
                            },
                        );
                    }
                }
            };
            if !rls_predicates.is_empty() || !predicates.is_empty() {
                // `Vec::retain`'s closure must return `bool`, so an
                // evaluation error is held and returned once the retain ends.
                let held = crate::data::executor::core_loop::filter_match::HeldEvalError::default();
                rows.retain(|row| {
                    held.check(|| {
                        let eval_row = if merged_join {
                            match crate::data::executor::handlers::join::with_bare_names(row) {
                                Ok(expanded) => std::borrow::Cow::Owned(expanded),
                                Err(e) => return Err(e),
                            }
                        } else {
                            std::borrow::Cow::Borrowed(row.as_slice())
                        };
                        ScanFilter::rls_then_where_binary(
                            &rls_predicates,
                            &predicates,
                            eval_row.as_ref(),
                            &crs,
                        )
                    })
                });
                if let Err(e) = held.finish::<_, ErrorCode>(()) {
                    return self.response_error(task, e);
                }
            }
        }

        // ── 3–4. Window functions, computed columns, and sort. ───────────────
        // Runs before sort so `ORDER BY` can name a window or computed alias.
        // Each window spec orders its own partitions, so the row order here
        // does not affect window results. Over merged join rows
        // (`qualifier.column`), temporarily expose left-wins bare column names
        // so predicates, computed columns, windows, and sort keys resolve bare
        // references (`total`, `cname`, left-wins `id`), then strip synthetic
        // bare keys so `SELECT *` output never duplicates fields.
        let needs_bare_eval = merged_join
            && (!window_functions_bytes.is_empty()
                || !computed_columns_bytes.is_empty()
                || !sort_keys.is_empty()
                || !projection.is_empty());
        let synthetic_bare_keys: std::collections::HashSet<String> = if needs_bare_eval {
            let mut added = std::collections::HashSet::new();
            let mut expanded = Vec::with_capacity(rows.len());
            for row in rows {
                collect_added_bare_keys(&row, &mut added);
                match crate::data::executor::handlers::join::with_bare_names(&row) {
                    Ok(with_bare) => expanded.push(with_bare),
                    Err(e) => return self.response_error(task, e),
                }
            }
            rows = expanded;
            added
        } else {
            std::collections::HashSet::new()
        };

        if !window_functions_bytes.is_empty() || !computed_columns_bytes.is_empty() {
            rows = match apply_windows_and_computed(
                rows,
                window_functions_bytes,
                computed_columns_bytes,
                &crs,
            ) {
                Ok(r) => r,
                Err(e) => return self.response_error(task, e),
            };
        }

        // Sort runs before offset: `ORDER BY ... OFFSET n` skips the first `n`
        // rows of the SORTED set, not the decoded set.
        if !sort_keys.is_empty()
            && let Err(e) = sort_msgpack_rows(&mut rows, sort_keys, &crs)
        {
            return self.response_error(task, e);
        }

        // Strip synthetic bare keys ONLY when emitting unprojected rows
        // (`SELECT *`). Explicit projections need the left-wins bare keys so
        // downstream `response_shape::project_row` finds bare/alias-qualified
        // names (`id`, `t.id`, `total`, `t.total`) without dropping values.
        if !synthetic_bare_keys.is_empty() && projection.is_empty() {
            rows = match rows
                .into_iter()
                .map(|row| strip_synthetic_keys(&row, &synthetic_bare_keys))
                .collect::<crate::Result<Vec<_>>>()
            {
                Ok(r) => r,
                Err(error) => return self.response_error(task, error),
            };
        }

        // ── 5. Distinct (on the would-be projected row). ──────────────────────
        // Deduplicate on the projected shape so SQL DISTINCT semantics are
        // honoured: two rows with the same projected columns but different
        // non-projected columns are considered equal.
        if distinct {
            let mut seen: std::collections::HashSet<Vec<String>> = std::collections::HashSet::new();
            let mut unique = Vec::with_capacity(rows.len());
            for row in rows {
                let key = distinct_row_key(&row, projection, join_sides);
                let key = match key {
                    Ok(key) => key,
                    Err(error) => return self.response_error(task, error),
                };
                if seen.insert(key) {
                    unique.push(row);
                }
            }
            rows = unique;
        }

        // ── 6. Offset. ────────────────────────────────────────────────────────
        if offset > 0 {
            if offset >= rows.len() {
                rows.clear();
            } else {
                rows.drain(..offset);
            }
        }

        // ── 7. Project. ───────────────────────────────────────────────────────
        let rows: Vec<Vec<u8>> = if projection.is_empty() {
            rows
        } else {
            match rows
                .into_iter()
                .map(|row| project_row_by_names(&row, projection, join_sides))
                .collect::<crate::Result<Vec<_>>>()
            {
                Ok(rows) => rows,
                Err(error) => return self.response_error(task, error),
            }
        };

        // ── 8. Limit. ─────────────────────────────────────────────────────────
        let rows = if let Some(n) = limit {
            rows.into_iter().take(n).collect()
        } else {
            rows
        };

        // ── 9. Emit. ──────────────────────────────────────────────────────────
        let payload = encode_binary_rows(&rows);
        self.response_with_payload(task, payload)
    }
}

/// A row key with its table qualifier removed (`a.attname` → `attname`).
fn bare_column(key: &str) -> &str {
    key.rsplit('.').next().unwrap_or(key)
}

/// Record every bare key that `with_bare_names` will add to `row`.
fn collect_added_bare_keys(row: &[u8], out: &mut std::collections::HashSet<String>) {
    let Ok(view) = ObjectView::new(row) else {
        return;
    };
    let mut existing = std::collections::HashSet::new();
    let mut qualified_bare = Vec::new();
    for field in view.fields() {
        let Ok((key, _)) = field else {
            return;
        };
        existing.insert(key);
        if let Some((_, column)) = key.rsplit_once('.')
            && !column.is_empty()
        {
            qualified_bare.push(column);
        }
    }
    for column in qualified_bare {
        if !existing.contains(column) {
            out.insert(column.to_owned());
        }
    }
}

/// Remove synthetic bare keys added temporarily for evaluation over merged
/// join rows so `SELECT *` output stays clean with no duplicated keys.
fn strip_synthetic_keys(
    row: &[u8],
    strip: &std::collections::HashSet<String>,
) -> crate::Result<Vec<u8>> {
    let view = ObjectView::new(row).map_err(provider_decode_error)?;
    let mut entries = Vec::new();
    let mut removed = false;
    for field in view.fields() {
        let (key, value) = field.map_err(provider_decode_error)?;
        view.decode_value(value).map_err(provider_decode_error)?;
        if strip.contains(key) {
            removed = true;
            continue;
        }
        entries.push((key, value));
    }
    if !removed {
        return Ok(row.to_vec());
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

/// The DISTINCT identity of `row` as projected: its column/value pairs by
/// canonical value identity, so `5`, `5.0` and `5.00` are one value and a
/// plain row and a native row of the same values are one row.
fn distinct_row_key(
    row: &[u8],
    projection: &[String],
    join_sides: &[String],
) -> crate::Result<Vec<String>> {
    let projected;
    let row = if projection.is_empty() {
        row
    } else {
        projected = project_row_by_names(row, projection, join_sides)?;
        &projected
    };
    crate::util::value_identity::named_row_identity(row)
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

fn provider_decode_error(error: impl std::fmt::Display) -> crate::Error {
    crate::Error::Codec {
        detail: format!("ProviderScan object row: {error}"),
    }
}

/// Decode a flat msgpack row array (the `encode_binary_rows` format) into
/// individual row byte vectors. Each element is a flat column map; its bytes are
/// returned verbatim so subsequent steps operate per-row without re-encoding.
/// Storage `{id, data}` wrappers are NOT handled here — they are flattened at
/// the Exchange-resolution boundary before reaching a relational operator.
fn decode_flat_row_array(bytes: &[u8]) -> crate::Result<Vec<Vec<u8>>> {
    if bytes.is_empty() {
        return Ok(Vec::new());
    }
    let (count, mut pos) = msgpack_scan::array_header(bytes, 0)
        .ok_or_else(|| provider_decode_error("expected row array"))?;
    let mut rows = Vec::new();
    for _ in 0..count {
        let end = msgpack_scan::skip_value(bytes, pos)
            .ok_or_else(|| provider_decode_error("truncated row array"))?;
        ObjectView::new(&bytes[pos..end])
            .map_err(provider_decode_error)?
            .decode()
            .map_err(provider_decode_error)?;
        rows.push(bytes[pos..end].to_vec());
        pos = end;
    }
    if pos != bytes.len() {
        return Err(provider_decode_error("trailing row array bytes"));
    }
    Ok(rows)
}

/// Read framed `[u32 LE len][row-bytes]` rows from a coordinator spill file,
/// bounding cumulative resident bytes to `budget_bytes` (`0` = unlimited).
fn read_spilled_flat_rows(
    path: &std::path::Path,
    budget_bytes: usize,
) -> crate::Result<Vec<Vec<u8>>> {
    let mut reader = crate::data::executor::handlers::join::FrameStreamReader::open(path)?;
    let mut rows = Vec::new();
    let mut budget = crate::data::executor::handlers::scan_budget::RowBudget::new(budget_bytes);
    while let Some(row) = reader.next_row()? {
        budget.charge(row.len()).map_err(crate::Error::DataPlane)?;
        ObjectView::new(&row)
            .map_err(provider_decode_error)?
            .decode()
            .map_err(provider_decode_error)?;
        rows.push(row);
    }
    Ok(rows)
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
fn project_row_by_names(
    row: &[u8],
    projection: &[String],
    join_sides: &[String],
) -> crate::Result<Vec<u8>> {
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
            entries.push((*key, *value));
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

#[cfg(test)]
#[path = "provider_scan_tests.rs"]
mod native_tests;
