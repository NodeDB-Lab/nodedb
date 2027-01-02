// SPDX-License-Identifier: BUSL-1.1

//! The lists of one plan node that name columns of its inputs.

use nodedb_sql::types::{
    AggregateExpr, DocumentIndexLookupPlan, Filter, LateralLoopPlan, LateralTopKPlan, Projection,
    RangeScanPlan, SortKey, SqlExpr, SqlPlan, TimeseriesScanPlan, WindowSpec,
};

use super::rekey::{RowKeys, rekey_projection};
use super::rename::Renamer;

/// Mutable views of one plan node's own column-naming lists. A child plan's
/// lists are not here: the walk reaches them at the child.
#[derive(Default)]
pub(super) struct Sites<'a> {
    projection: Option<&'a mut Vec<Projection>>,
    filters: Vec<&'a mut Vec<Filter>>,
    sort_keys: Option<&'a mut Vec<SortKey>>,
    windows: Option<&'a mut Vec<WindowSpec>>,
    group_by: Option<(&'a mut Vec<SqlExpr>, &'a mut Vec<Option<String>>)>,
    aggregates: Option<&'a mut Vec<AggregateExpr>>,
    join_keys: Option<&'a mut Vec<(String, String)>>,
    /// Single fields of the node's input rows, such as the merged-row key of
    /// an ON subquery.
    fields: Vec<&'a mut String>,
    condition: Option<&'a mut Option<SqlExpr>>,
    /// True when the node's own SELECT list writes rows a star can expose.
    rekeys: bool,
}

impl<'a> Sites<'a> {
    pub(super) fn of(plan: &'a mut SqlPlan) -> Self {
        match plan {
            SqlPlan::Scan {
                filters,
                projection,
                sort_keys,
                window_functions,
                ..
            }
            | SqlPlan::DocumentIndexLookup(DocumentIndexLookupPlan {
                filters,
                projection,
                sort_keys,
                window_functions,
                ..
            })
            | SqlPlan::Subquery {
                filters,
                projection,
                sort_keys,
                window_functions,
                ..
            } => Self {
                projection: Some(projection),
                filters: vec![filters],
                sort_keys: Some(sort_keys),
                windows: Some(window_functions),
                rekeys: true,
                ..Self::default()
            },
            SqlPlan::TimeseriesScan(TimeseriesScanPlan {
                filters,
                having,
                projection,
                sort_keys,
                ..
            }) => Self {
                projection: Some(projection),
                filters: vec![filters, having],
                sort_keys: Some(sort_keys),
                rekeys: true,
                ..Self::default()
            },
            SqlPlan::RangeScan(RangeScanPlan {
                filters,
                projection,
                sort_keys,
                ..
            }) => Self {
                projection: Some(projection),
                filters: vec![filters],
                sort_keys: Some(sort_keys),
                rekeys: true,
                ..Self::default()
            },
            SqlPlan::PointGet { projection, .. } => Self {
                projection: Some(projection),
                rekeys: true,
                ..Self::default()
            },
            SqlPlan::Aggregate {
                group_by,
                group_by_aliases,
                aggregates,
                having,
                sort_keys,
                ..
            } => Self {
                filters: vec![having],
                sort_keys: Some(sort_keys),
                group_by: Some((group_by, group_by_aliases)),
                aggregates: Some(aggregates),
                ..Self::default()
            },
            SqlPlan::Join {
                on,
                condition,
                projection,
                filters,
                ..
            } => Self {
                projection: Some(projection),
                filters: vec![filters],
                join_keys: Some(on),
                condition: Some(condition),
                rekeys: true,
                ..Self::default()
            },
            // Each ON subquery's comparison and merged-row keys read the
            // merged row, as the ON filters do.
            SqlPlan::LateralTopK(LateralTopKPlan {
                projection,
                join_filters,
                on_subqueries,
                ..
            })
            | SqlPlan::LateralLoop(LateralLoopPlan {
                projection,
                join_filters,
                on_subqueries,
                ..
            }) => {
                let mut filters = vec![join_filters];
                let mut fields = Vec::new();
                for on in on_subqueries.iter_mut() {
                    filters.push(&mut on.filters);
                    fields.extend(on.keys.iter_mut().map(|(merged, _)| merged));
                }
                Self {
                    projection: Some(projection),
                    filters,
                    fields,
                    ..Self::default()
                }
            }
            // Every other node names no input column a star beside a
            // computed entry writes.
            SqlPlan::SpatialScan { .. }
            | SqlPlan::VectorSearch { .. }
            | SqlPlan::MultiVectorSearch { .. }
            | SqlPlan::SparseSearch { .. }
            | SqlPlan::TextSearch(_)
            | SqlPlan::HybridSearch(_)
            | SqlPlan::HybridSearchTriple(_)
            | SqlPlan::RecursiveScan(_)
            | SqlPlan::Cte(_)
            | SqlPlan::ConstantResult { .. }
            | SqlPlan::Insert { .. }
            | SqlPlan::KvInsert { .. }
            | SqlPlan::Upsert { .. }
            | SqlPlan::InsertSelect { .. }
            | SqlPlan::Update { .. }
            | SqlPlan::UpdateFrom { .. }
            | SqlPlan::Delete { .. }
            | SqlPlan::Truncate { .. }
            | SqlPlan::VectorPrimaryTruncate { .. }
            | SqlPlan::TimeseriesIngest { .. }
            | SqlPlan::Union { .. }
            | SqlPlan::Intersect { .. }
            | SqlPlan::Except { .. }
            | SqlPlan::RecursiveValue { .. }
            | SqlPlan::CreateArray { .. }
            | SqlPlan::DropArray { .. }
            | SqlPlan::AlterArray { .. }
            | SqlPlan::InsertArray { .. }
            | SqlPlan::DeleteArray { .. }
            | SqlPlan::ArraySlice { .. }
            | SqlPlan::ArrayAgg { .. }
            | SqlPlan::ArrayElementwise { .. }
            | SqlPlan::ArrayFlush { .. }
            | SqlPlan::ArrayCompact { .. }
            | SqlPlan::Merge { .. }
            | SqlPlan::VectorPrimaryInsert { .. }
            | SqlPlan::VectorPrimaryDelete { .. }
            | SqlPlan::VectorPrimaryUpdate { .. }
            | SqlPlan::CreateIndex { .. }
            | SqlPlan::DropIndex { .. } => Self::default(),
        }
    }

    /// Point every list at the keys `renamer` names.
    pub(super) fn rename(&mut self, renamer: &Renamer<'_>) {
        if renamer.keys.is_empty() {
            return;
        }
        if let Some(projection) = self.projection.as_deref_mut() {
            renamer.projection(projection);
        }
        for filters in &mut self.filters {
            renamer.filters(filters);
        }
        if let Some(sort_keys) = self.sort_keys.as_deref_mut() {
            renamer.sort_keys(sort_keys);
        }
        if let Some(windows) = self.windows.as_deref_mut() {
            renamer.windows(windows);
        }
        if let Some((group_by, aliases)) = &mut self.group_by {
            renamer.group_by(group_by, aliases);
        }
        if let Some(aggregates) = self.aggregates.as_deref_mut() {
            renamer.aggregates(aggregates);
        }
        if let Some(on) = self.join_keys.as_deref_mut() {
            renamer.join_keys(on);
        }
        for field in &mut self.fields {
            renamer.field(field);
        }
        if let Some(Some(condition)) = self.condition.as_deref_mut() {
            renamer.expr(condition);
        }
    }

    /// Rekey the node's own computed entries beside a star, and return each
    /// alias with its key.
    pub(super) fn rekey(self) -> RowKeys {
        if !self.rekeys {
            return RowKeys::new();
        }
        let Some(projection) = self.projection else {
            return RowKeys::new();
        };
        let mut no_windows: Vec<WindowSpec> = Vec::new();
        let mut no_sort_keys: Vec<SortKey> = Vec::new();
        let windows: &mut [WindowSpec] = match self.windows {
            Some(windows) => windows,
            None => &mut no_windows,
        };
        let sort_keys: &mut [SortKey] = match self.sort_keys {
            Some(sort_keys) => sort_keys,
            None => &mut no_sort_keys,
        };
        rekey_projection(projection, windows, sort_keys)
    }
}
