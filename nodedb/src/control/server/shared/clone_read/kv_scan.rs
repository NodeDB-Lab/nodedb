// SPDX-License-Identifier: BUSL-1.1

//! Clone reads of a plain KV scan.
//!
//! Each side of the read runs as a sync envelope scan, so every row arrives
//! named by its real KV key. The merge shadows and tombstones rows by that
//! key. The merged envelopes then unwrap to the plain rows a KV scan answers.
//!
//! An envelope scan carries no projection, computed column or sort key. A row
//! limit cut on one side drops rows the merge needs, so each side reads every
//! row. The merged rows then take the scan's computed columns, sort,
//! projection and limit in one tail. The tail also carries every post-process
//! layer above the scan. It runs once, over the full merged set.

use nodedb_physical::physical_plan::{ExchangeOp, KvOp, PhysicalPlan, QueryOp, SortKeySpec};
use nodedb_physical::physical_task::PhysicalTask;
use nodedb_query::msgpack_scan;

use super::kv_read::{KvRead, PlainKvScan, kv_read};

/// The relational tail a plain KV scan read applies to its merged rows.
pub(super) struct KvScanTail {
    pub(super) collection: nodedb_types::QualifiedCollection,
    computed_columns: Vec<u8>,
    projection: Vec<String>,
    sort_keys: Vec<SortKeySpec>,
    limit: Option<usize>,
    /// Post-process layers above the scan, innermost first.
    layers: Vec<PostProcessLayer>,
}

/// The fields of one `QueryOp::PostProcess` node above the scan.
struct PostProcessLayer {
    filters: Vec<u8>,
    projection: Vec<String>,
    computed_columns: Vec<u8>,
    window_functions: Vec<u8>,
    sort_keys: Vec<SortKeySpec>,
    limit: Option<usize>,
    offset: usize,
    distinct: bool,
}

/// Turn a plain KV scan read's target and source tasks into envelope scans.
/// Returns the tail the merged rows take, `None` when the target is no plain
/// KV scan read. Every other read returns its tasks unchanged.
///
/// # Errors
///
/// Computed column bytes that do not decode. A source task that is no plain
/// KV scan read, when its target is one.
pub(super) fn read_kv_scans_as_envelopes(
    target: PhysicalTask,
    sources: Vec<PhysicalTask>,
) -> crate::Result<(PhysicalTask, Vec<PhysicalTask>, Option<KvScanTail>)> {
    let Some((scan, tail)) = split_kv_scan(&target.plan)? else {
        return Ok((target, sources, None));
    };
    let sources = sources
        .into_iter()
        .map(|task| {
            let Some((source_scan, _)) = split_kv_scan(&task.plan)? else {
                return Err(crate::Error::Internal {
                    detail: "clone read: the source read of a KV scan is no KV scan".into(),
                });
            };
            Ok(PhysicalTask {
                plan: source_scan,
                ..task
            })
        })
        .collect::<crate::Result<Vec<_>>>()?;
    Ok((
        PhysicalTask {
            plan: scan,
            ..target
        },
        sources,
        Some(tail),
    ))
}

/// Split a plain KV scan read into the envelope scan each side runs and the
/// tail the merged rows take. `None` when `plan` is no plain KV scan read.
///
/// The envelope scan keeps the plan's innermost gather, so it fans out to
/// every core as the plan does. Post-process layers move to the tail.
///
/// # Errors
///
/// Computed column bytes that do not decode.
pub(super) fn split_kv_scan(
    plan: &PhysicalPlan,
) -> crate::Result<Option<(PhysicalPlan, KvScanTail)>> {
    match plan {
        PhysicalPlan::Query(QueryOp::Exchange(op)) => {
            let Some((scan, tail)) = split_kv_scan(&op.child)? else {
                return Ok(None);
            };
            let scan = if is_exchange(&scan) {
                scan
            } else {
                PhysicalPlan::Query(QueryOp::Exchange(ExchangeOp {
                    child: Box::new(scan),
                    mode: op.mode.clone(),
                }))
            };
            Ok(Some((scan, tail)))
        }
        PhysicalPlan::Query(QueryOp::PostProcess {
            input,
            filters,
            projection,
            computed_columns,
            window_functions,
            sort_keys,
            limit,
            offset,
            distinct,
        }) => {
            let Some((scan, mut tail)) = split_kv_scan(input)? else {
                return Ok(None);
            };
            tail.layers.push(PostProcessLayer {
                filters: filters.clone(),
                projection: projection.clone(),
                computed_columns: computed_columns.clone(),
                window_functions: window_functions.clone(),
                sort_keys: sort_keys.clone(),
                limit: *limit,
                offset: *offset,
                distinct: *distinct,
            });
            Ok(Some((scan, tail)))
        }
        PhysicalPlan::Kv(op) => match kv_read(op) {
            KvRead::PlainScan(scan) => envelope_leaf(scan).map(Some),
            KvRead::EnvelopeScan | KvRead::Point(_) | KvRead::Batch | KvRead::Unkeyed => Ok(None),
        },
        PhysicalPlan::Query(_)
        | PhysicalPlan::Vector(_)
        | PhysicalPlan::Graph(_)
        | PhysicalPlan::Document(_)
        | PhysicalPlan::Text(_)
        | PhysicalPlan::Columnar(_)
        | PhysicalPlan::Timeseries(_)
        | PhysicalPlan::Spatial(_)
        | PhysicalPlan::Crdt(_)
        | PhysicalPlan::Meta(_)
        | PhysicalPlan::Array(_)
        | PhysicalPlan::ClusterArray(_)
        | PhysicalPlan::ClusterEvent(_) => Ok(None),
    }
}

/// Whether `plan` is an `Exchange` node.
fn is_exchange(plan: &PhysicalPlan) -> bool {
    matches!(plan, PhysicalPlan::Query(QueryOp::Exchange(_)))
}

/// The envelope scan for one plain KV scan, and the tail it leaves.
fn envelope_leaf(scan: PlainKvScan<'_>) -> crate::Result<(PhysicalPlan, KvScanTail)> {
    let tail = KvScanTail {
        collection: scan.collection.clone(),
        computed_columns: scan.computed_columns.to_vec(),
        projection: tail_projection(scan.projection, scan.computed_columns)?,
        sort_keys: scan.sort_keys.to_vec(),
        limit: (scan.count != usize::MAX).then_some(scan.count),
        layers: Vec::new(),
    };
    let plan = PhysicalPlan::Kv(KvOp::Scan {
        collection: scan.collection.clone(),
        cursor: scan.cursor.to_vec(),
        // The Data Plane bounds an unlimited scan by its byte budget and
        // fails loudly past it.
        count: usize::MAX,
        filters: scan.filters.to_vec(),
        rls_filters: scan.rls_filters.to_vec(),
        projection: Vec::new(),
        computed_columns: Vec::new(),
        match_pattern: scan.match_pattern.cloned(),
        sort_keys: Vec::new(),
        surrogate_ceiling: scan.surrogate_ceiling,
        system_time: scan.system_time,
        sync_envelopes: true,
    });
    Ok((plan, tail))
}

/// The tail projection for a KV scan's `projection`.
///
/// A KV scan keeps its named columns plus every computed alias. The tail
/// keeps only the names it lists, so it lists each alias too.
fn tail_projection(projection: &[String], computed_columns: &[u8]) -> crate::Result<Vec<String>> {
    if projection.is_empty() || computed_columns.is_empty() {
        return Ok(projection.to_vec());
    }
    let computed: Vec<nodedb_query::expr::ComputedColumn> = zerompk::from_msgpack(computed_columns)
        .map_err(|e| crate::Error::Codec {
            detail: format!("clone read of a KV scan: computed columns do not decode: {e}"),
        })?;
    let mut names = projection.to_vec();
    for column in computed {
        if !names.contains(&column.alias) {
            names.push(column.alias);
        }
    }
    Ok(names)
}

impl KvScanTail {
    /// Whether the tail leaves the merged rows as they are.
    pub(super) fn is_empty(&self) -> bool {
        self.computed_columns.is_empty()
            && self.projection.is_empty()
            && self.sort_keys.is_empty()
            && self.limit.is_none()
            && self.layers.is_empty()
    }

    /// The plan that applies the tail to `rows`, a msgpack array of plain
    /// rows. It reads no collection, so it runs on one core.
    pub(super) fn into_plan(self, rows: Vec<u8>) -> PhysicalPlan {
        let mut plan = PhysicalPlan::Query(QueryOp::ProviderScan {
            provider: None,
            rows,
            // The clone read authorized every collection these rows came from.
            sources: Vec::new(),
            filters: Vec::new(),
            rls_filters: Vec::new(),
            projection: self.projection,
            computed_columns: self.computed_columns,
            window_functions: Vec::new(),
            sort_keys: self.sort_keys,
            limit: self.limit,
            offset: 0,
            distinct: false,
            // The rows were read at their own cut.
            system_time: nodedb_types::SystemTimeScope::Current,
            spill_path: None,
        });
        for layer in self.layers {
            plan = PhysicalPlan::Query(QueryOp::PostProcess {
                input: Box::new(plan),
                filters: layer.filters,
                projection: layer.projection,
                computed_columns: layer.computed_columns,
                window_functions: layer.window_functions,
                sort_keys: layer.sort_keys,
                limit: layer.limit,
                offset: layer.offset,
                distinct: layer.distinct,
            });
        }
        plan
    }
}

/// Unwrap a msgpack array of stamped envelopes into the array of the plain
/// rows they carry, in the same order. An empty payload stays empty.
///
/// # Errors
///
/// A payload that is not envelope arrays.
#[cfg(test)]
pub(super) fn unwrap_envelopes(payload: &[u8]) -> crate::Result<Vec<u8>> {
    unwrap_envelopes_with_shape(payload, msgpack_scan::KvRowShape::default())
}

/// Unwrap stamped KV envelopes and apply `shape` (declared PK alias and
/// single-value column mapping) to each inner row.
///
/// # Errors
///
/// A payload that is not envelope arrays, or a native row that fails to encode.
pub(super) fn unwrap_envelopes_with_shape(
    payload: &[u8],
    shape: msgpack_scan::KvRowShape<'_>,
) -> crate::Result<Vec<u8>> {
    if payload.is_empty() {
        return Ok(Vec::new());
    }
    let rows = crate::data::executor::response_codec::scan_stamped_rows(payload)?;
    let mut buf = Vec::with_capacity(payload.len());
    msgpack_scan::write_array_header(&mut buf, rows.len());
    let is_default = shape == msgpack_scan::KvRowShape::default();
    for row in rows {
        if is_default {
            buf.extend_from_slice(&row.data);
        } else {
            let shaped = msgpack_scan::reshape_kv_row(&row.id, &row.data, shape)?;
            buf.extend_from_slice(&shaped);
        }
    }
    Ok(buf)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::data::executor::response_codec::{StampedRow, encode_stamped_document_rows};
    use nodedb_physical::physical_plan::ExchangeMode;
    use nodedb_types::{QualifiedCollection, SystemTimeScope};

    fn plain_scan(count: usize, sort_keys: Vec<SortKeySpec>) -> PhysicalPlan {
        PhysicalPlan::Kv(KvOp::Scan {
            collection: QualifiedCollection::new(nodedb_types::DatabaseId::new(1025), "kv"),
            cursor: Vec::new(),
            count,
            filters: Vec::new(),
            rls_filters: Vec::new(),
            projection: Vec::new(),
            computed_columns: Vec::new(),
            match_pattern: None,
            sort_keys,
            surrogate_ceiling: Some(9),
            system_time: SystemTimeScope::Current,
            sync_envelopes: false,
        })
    }

    fn gather(child: PhysicalPlan) -> PhysicalPlan {
        PhysicalPlan::Query(QueryOp::Exchange(ExchangeOp {
            child: Box::new(child),
            mode: ExchangeMode::Gather {
                as_aggregate: false,
            },
        }))
    }

    /// A limited scan reads every row as envelopes, under its gather, and
    /// leaves the limit to the tail.
    #[test]
    fn a_limited_scan_reads_every_row_and_cuts_in_the_tail() {
        let (scan, tail) = split_kv_scan(&gather(plain_scan(2, Vec::new())))
            .expect("split")
            .expect("a plain KV scan read");
        let PhysicalPlan::Query(QueryOp::Exchange(op)) = &scan else {
            panic!("the envelope scan keeps its gather: {scan:?}");
        };
        let PhysicalPlan::Kv(KvOp::Scan {
            count,
            sync_envelopes,
            surrogate_ceiling,
            ..
        }) = op.child.as_ref()
        else {
            panic!("the gather wraps the envelope scan: {scan:?}");
        };
        assert_eq!(*count, usize::MAX);
        assert!(*sync_envelopes);
        assert_eq!(*surrogate_ceiling, Some(9));
        assert_eq!(tail.limit, Some(2));
        assert!(!tail.is_empty());
    }

    /// An unlimited, unsorted scan with no layer leaves the rows as they are.
    #[test]
    fn a_bare_scan_has_an_empty_tail() {
        let (_, tail) = split_kv_scan(&gather(plain_scan(usize::MAX, Vec::new())))
            .expect("split")
            .expect("a plain KV scan read");
        assert!(tail.is_empty());
    }

    /// A sort key moves to the tail and off the envelope scan.
    #[test]
    fn a_sort_key_moves_to_the_tail() {
        let sort = vec![SortKeySpec::column("v", true)];
        let (scan, tail) = split_kv_scan(&plain_scan(usize::MAX, sort.clone()))
            .expect("split")
            .expect("a plain KV scan read");
        let PhysicalPlan::Kv(KvOp::Scan { sort_keys, .. }) = &scan else {
            panic!("a bare scan splits to a bare envelope scan: {scan:?}");
        };
        assert!(sort_keys.is_empty());
        assert_eq!(tail.sort_keys, sort);
    }

    /// An envelope scan is no plain scan read: it keeps its own path.
    #[test]
    fn an_envelope_scan_does_not_split() {
        let PhysicalPlan::Kv(KvOp::Scan {
            collection,
            filters,
            rls_filters,
            ..
        }) = plain_scan(usize::MAX, Vec::new())
        else {
            panic!("fixture is a KV scan");
        };
        let envelope = PhysicalPlan::Kv(KvOp::Scan {
            collection,
            cursor: Vec::new(),
            count: usize::MAX,
            filters,
            rls_filters,
            projection: Vec::new(),
            computed_columns: Vec::new(),
            match_pattern: None,
            sort_keys: Vec::new(),
            surrogate_ceiling: None,
            system_time: SystemTimeScope::Current,
            sync_envelopes: true,
        });
        assert!(split_kv_scan(&envelope).expect("split").is_none());
    }

    /// Unwrapping yields each envelope's row bytes, never its `id`.
    #[test]
    fn envelopes_unwrap_to_their_rows() {
        let row = msgpack_scan::build_str_map(&[("key", "decoy"), ("v", "a")]);
        let payload = encode_stamped_document_rows(&[StampedRow {
            id: "real".into(),
            data: row.clone(),
            valid_from_ms: i64::MIN,
            valid_until_ms: i64::MAX,
        }]);
        let plain = unwrap_envelopes(&payload).expect("unwrap");
        let mut expected = Vec::new();
        msgpack_scan::write_array_header(&mut expected, 1);
        expected.extend_from_slice(&row);
        assert_eq!(plain, expected);
    }
}
