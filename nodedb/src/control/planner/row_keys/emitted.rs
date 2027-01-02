// SPDX-License-Identifier: BUSL-1.1

//! The keys a plan writes, read from the plan alone.

use nodedb_physical::physical_plan::{JoinProjection, PhysicalPlan, QueryOp, SideRows};
use nodedb_query::expr::ComputedColumn;

use super::sides::merged_join_sides;
use crate::bridge::window_func::WindowFuncSpec;

/// The keys of the rows a plan emits.
#[derive(Debug, Clone, Default, PartialEq)]
pub(crate) struct RowKeys {
    /// Every key, when the plan lists them. `None` when a row can hold a key
    /// that no list names.
    pub listed: Option<Vec<String>>,
    /// Whether a reader also finds `qualifier.column` under `column`.
    pub bare_names: bool,
}

impl RowKeys {
    fn open(bare_names: bool) -> Self {
        Self {
            listed: None,
            bare_names,
        }
    }

    fn of(listed: Vec<String>, bare_names: bool) -> Self {
        Self {
            listed: Some(listed),
            bare_names,
        }
    }

    /// The keys once a named relation ends the qualifiers of a join.
    fn under_bare_names(self) -> Self {
        Self {
            listed: self
                .listed
                .map(|keys| keys.iter().map(|key| column_of(key).to_string()).collect()),
            bare_names: false,
        }
    }

    /// Whether a row holds the key `name` itself. An open row answers yes.
    pub(crate) fn holds(&self, name: &str) -> bool {
        self.listed
            .as_ref()
            .is_none_or(|listed| listed.iter().any(|key| key == name))
    }

    /// Whether a read of `name` finds a key. An open row answers yes.
    pub(crate) fn answers(&self, name: &str) -> bool {
        let Some(listed) = &self.listed else {
            return true;
        };
        listed.iter().any(|key| {
            key == name
                || (self.bare_names && column_of(key) == name)
                // `q.x` over the key `x`, and a path into the document `x`.
                || column_of(name) == key
                || name.split_once('.').is_some_and(|(head, _)| head == key)
        })
    }
}

/// The column part of `qualifier.column`.
fn column_of(key: &str) -> &str {
    key.rsplit_once('.').map_or(key, |(_, column)| column)
}

/// The keys of the rows `plan` emits.
///
/// Each query op has an arm, so a new op does not compile until it states its
/// keys.
pub(crate) fn emitted(plan: &PhysicalPlan) -> RowKeys {
    let PhysicalPlan::Query(op) = plan else {
        return RowKeys::default();
    };
    let bare_names = merged_join_sides(plan).is_some();
    match op {
        QueryOp::Exchange(exchange) => emitted(&exchange.child),
        QueryOp::UnbudgetedScan(inner) => emitted(inner),
        QueryOp::PostProcess {
            input,
            input_rows,
            projection,
            computed_columns,
            window_functions,
            ..
        } => tail_keys(
            match input_rows {
                SideRows::Derived => emitted(input).under_bare_names(),
                SideRows::Plain | SideRows::Chain => emitted(input),
            },
            projection,
            computed_columns,
            window_functions,
            bare_names,
        ),
        QueryOp::HashJoin {
            projection,
            computed_projection,
            ..
        } => match computed_names(computed_projection) {
            Some(names) if !names.is_empty() => listed(names, bare_names),
            Some(_) => join_list(projection, bare_names),
            None => RowKeys::open(bare_names),
        },
        QueryOp::LateralTopK { projection, .. } | QueryOp::LateralLoop { projection, .. } => {
            join_list(projection, bare_names)
        }
        // Branches that pair by position take the keys of the first one.
        QueryOp::SetOp { columns, .. } => match columns.split_first() {
            Some((first, rest))
                if !first.is_empty() && rest.iter().all(|branch| branch.len() == first.len()) =>
            {
                listed(first.clone(), bare_names)
            }
            Some(_) | None => RowKeys::open(bare_names),
        },
        // A stored row can hold a field that no list names. An aggregate names
        // its rows by rules of its own.
        QueryOp::NestedLoopJoin { .. }
        | QueryOp::SortMergeJoin { .. }
        | QueryOp::ShuffleJoinConsume { .. }
        | QueryOp::ProviderScan { .. }
        | QueryOp::Aggregate { .. }
        | QueryOp::PartialAggregate { .. }
        | QueryOp::PartialAggregateState { .. }
        | QueryOp::ShuffleAggregateConsume { .. }
        | QueryOp::FacetCounts { .. }
        | QueryOp::RecursiveScan { .. }
        | QueryOp::RecursiveValue { .. } => RowKeys::open(bare_names),
    }
}

/// The keys of a tail: its list, else every key of its input and each value it
/// computes.
fn tail_keys(
    input: RowKeys,
    projection: &[String],
    computed: &[u8],
    windows: &[u8],
    bare_names: bool,
) -> RowKeys {
    if !projection.is_empty() {
        return listed(projection.to_vec(), bare_names);
    }
    let (Some(mut keys), Some(computed), Some(windows)) = (
        input.listed,
        computed_names(computed),
        window_names(windows),
    ) else {
        return RowKeys::open(bare_names);
    };
    keys.extend(computed);
    keys.extend(windows);
    listed(keys, bare_names)
}

fn join_list(projection: &[JoinProjection], bare_names: bool) -> RowKeys {
    if projection.is_empty() {
        return RowKeys::open(bare_names);
    }
    listed(
        projection.iter().map(|item| item.output.clone()).collect(),
        bare_names,
    )
}

/// `keys`, or an open row when one of them is a star.
fn listed(keys: Vec<String>, bare_names: bool) -> RowKeys {
    if keys.iter().any(|key| is_star(key)) {
        RowKeys::open(bare_names)
    } else {
        RowKeys::of(keys, bare_names)
    }
}

pub(super) fn is_star(name: &str) -> bool {
    name == "*" || name.ends_with(".*")
}

/// The names a serialized `Vec<ComputedColumn>` writes. `None` when it does
/// not decode: the executor reports that.
pub(super) fn computed_names(bytes: &[u8]) -> Option<Vec<String>> {
    if bytes.is_empty() {
        return Some(Vec::new());
    }
    let columns: Vec<ComputedColumn> = zerompk::from_msgpack(bytes).ok()?;
    Some(columns.into_iter().map(|column| column.alias).collect())
}

/// The names a serialized `Vec<WindowFuncSpec>` writes.
pub(super) fn window_names(bytes: &[u8]) -> Option<Vec<String>> {
    if bytes.is_empty() {
        return Some(Vec::new());
    }
    let specs: Vec<WindowFuncSpec> = zerompk::from_msgpack(bytes).ok()?;
    Some(specs.into_iter().map(|spec| spec.alias).collect())
}
