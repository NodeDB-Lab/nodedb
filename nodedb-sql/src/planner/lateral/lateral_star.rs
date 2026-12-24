// SPDX-License-Identifier: Apache-2.0

//! A star over the merged rows of a LATERAL join.
//!
//! A merged row carries every stored inner field, while the lateral relation
//! exposes only its inner SELECT list. So a star that reaches the lateral
//! relation lists that SELECT list, and no reader of the rows sees another
//! inner field.
//!
//! A star over closed relations takes its columns from the catalog. A star
//! that reaches an open relation takes them from the rows, so the join under
//! it needs a tail that names the exposed columns.

use sqlparser::ast;

use super::body::LateralBody;
use super::subquery::is_lateral_derived;
use crate::resolver::columns::TableScope;
use crate::resolver::derived::factor_reference_name;
use crate::types::{JoinType, LateralLoopPlan, LateralTopKPlan, Projection, SqlExpr, SqlPlan};

/// The columns one lateral relation of a FROM clause exposes.
struct LateralList {
    alias: String,
    entries: Vec<Projection>,
}

/// The lateral relations whose merged rows carry fields they do not expose.
pub(crate) struct NarrowedLaterals<'a> {
    lists: Vec<LateralList>,
    scope: &'a TableScope,
}

impl<'a> NarrowedLaterals<'a> {
    /// The narrowed lateral relations of `from` that `plan` joins.
    pub(crate) fn of_plan(
        plan: &SqlPlan,
        from: &[ast::TableWithJoins],
        scope: &'a TableScope,
    ) -> Self {
        let mut lists = Vec::new();
        push_lists(plan, &lateral_names(from), &mut lists);
        Self::narrowed(lists, scope)
    }

    /// The narrowed lateral relations of `body`, the last join of `from`.
    pub(super) fn of_body(
        body: &LateralBody,
        alias: &str,
        from: &[ast::TableWithJoins],
        scope: &'a TableScope,
    ) -> Self {
        let mut lists = Vec::new();
        push_lists(body.outer(), &lateral_names(from), &mut lists);
        push_list(alias, body.inner_list(), &mut lists);
        Self::narrowed(lists, scope)
    }

    /// `lists` without each relation that exposes every stored field. A
    /// relation whose rows carry no qualifier has no qualified star, so a
    /// FROM clause that reads one keeps its stars whole.
    fn narrowed(mut lists: Vec<LateralList>, scope: &'a TableScope) -> Self {
        lists.retain(|list| !keeps_every_field(&list.entries));
        if scope
            .tables_in_order()
            .any(|table| table.row_qualifier().is_none())
        {
            lists.clear();
        }
        Self { lists, scope }
    }

    /// Whether a star of `projection` that reaches a narrowed relation reads
    /// its columns from the rows. One open relation in the FROM clause makes
    /// every star read them there.
    pub(crate) fn read_from_rows(&self, projection: &[Projection]) -> bool {
        projection.iter().any(|entry| match entry {
            Projection::Star => !self.lists.is_empty(),
            Projection::QualifiedStar(qualifier) => self.entries(qualifier).is_some(),
            Projection::Column(_) | Projection::Computed { .. } | Projection::CpComputed { .. } => {
                false
            }
        }) && self
            .scope
            .tables_in_order()
            .any(|table| table.info.open_schema && self.entries(table.ref_name()).is_none())
    }

    /// `projection` with each `*` as one star per relation, in FROM order,
    /// when a relation is narrowed.
    pub(crate) fn split_stars(&self, projection: Vec<Projection>) -> Vec<Projection> {
        if self.lists.is_empty() {
            return projection;
        }
        projection
            .into_iter()
            .flat_map(|entry| match entry {
                Projection::Star => self
                    .scope
                    .tables_in_order()
                    .map(|table| Projection::QualifiedStar(table.ref_name().to_string()))
                    .collect::<Vec<_>>(),
                other => vec![other],
            })
            .collect()
    }

    /// `projection` with each star split per relation, and each star over a
    /// narrowed relation replaced by the columns that relation exposes.
    pub(crate) fn list_columns(&self, projection: Vec<Projection>) -> Vec<Projection> {
        let mut out = Vec::with_capacity(projection.len());
        for entry in self.split_stars(projection) {
            let listed = match &entry {
                Projection::QualifiedStar(qualifier) => self
                    .entries(qualifier)
                    .map(|entries| (qualifier.as_str(), entries)),
                Projection::Star
                | Projection::Column(_)
                | Projection::Computed { .. }
                | Projection::CpComputed { .. } => None,
            };
            match listed {
                Some((alias, entries)) => {
                    out.extend(entries.iter().filter_map(|inner| exposed(inner, alias)));
                }
                None => out.push(entry),
            }
        }
        out
    }

    /// The inner SELECT list of the narrowed relation `alias`. A nested
    /// FROM clause can hold the same alias deeper in the plan, so the last
    /// list, the outermost, answers.
    fn entries(&self, alias: &str) -> Option<&[Projection]> {
        self.lists
            .iter()
            .rev()
            .find(|list| list.alias == alias)
            .map(|list| list.entries.as_slice())
    }
}

/// The aliases of the LATERAL subqueries of `from`.
fn lateral_names(from: &[ast::TableWithJoins]) -> Vec<String> {
    from.iter()
        .flat_map(|item| {
            std::iter::once(&item.relation).chain(item.joins.iter().map(|join| &join.relation))
        })
        .filter(|factor| is_lateral_derived(factor))
        .filter_map(factor_reference_name)
        .collect()
}

fn push_list(alias: &str, entries: &[Projection], out: &mut Vec<LateralList>) {
    out.push(LateralList {
        alias: alias.to_string(),
        entries: entries.to_vec(),
    });
}

/// Push the inner SELECT list of each lateral relation named in `names` that
/// `plan` joins, innermost first.
fn push_lists(plan: &SqlPlan, names: &[String], out: &mut Vec<LateralList>) {
    if let SqlPlan::LateralTopK(LateralTopKPlan {
        outer,
        inner_projection,
        lateral_alias,
        ..
    }) = plan
    {
        push_lists(outer, names, out);
        if names.contains(lateral_alias) {
            push_list(lateral_alias, inner_projection, out);
        }
    } else if let SqlPlan::LateralLoop(LateralLoopPlan {
        outer,
        inner,
        lateral_alias,
        ..
    }) = plan
    {
        push_lists(outer, names, out);
        if names.contains(lateral_alias)
            && let SqlPlan::Scan { projection, .. } = inner.as_ref()
        {
            push_list(lateral_alias, projection, out);
        }
    } else if let SqlPlan::Join {
        left,
        right,
        join_type,
        ..
    } = plan
    {
        push_lists(left, names, out);
        match right.as_ref() {
            SqlPlan::Scan {
                alias: Some(alias),
                projection,
                ..
            } if matches!(join_type, JoinType::Inner | JoinType::Left) && names.contains(alias) => {
                push_list(alias, projection, out);
            }
            other => push_lists(other, names, out),
        }
    } else if let SqlPlan::Subquery {
        input, projection, ..
    } = plan
        && projection.is_empty()
    {
        push_lists(input, names, out);
    }
}

/// Whether the inner SELECT list exposes every stored field.
fn keeps_every_field(inner_list: &[Projection]) -> bool {
    inner_list.is_empty()
        || inner_list
            .iter()
            .any(|p| matches!(p, Projection::Star | Projection::QualifiedStar(_)))
}

/// The merged-row column one inner SELECT-list entry exposes, by its output
/// name. A reader of an output name finds the key its value is under.
fn exposed(inner: &Projection, alias: &str) -> Option<Projection> {
    match inner {
        // An outer column keeps its own qualifier.
        Projection::Column(name) if name.contains('.') => Some(Projection::Column(name.clone())),
        Projection::Column(name) => Some(Projection::Column(format!("{alias}.{name}"))),
        Projection::Computed {
            expr: SqlExpr::Column { table: Some(_), .. },
            ..
        } => Some(inner.clone()),
        Projection::Computed { alias: output, .. } => {
            Some(Projection::Column(format!("{alias}.{output}")))
        }
        // The planner refuses a Control-Plane inner entry, and a list with a
        // star narrows nothing.
        Projection::CpComputed { .. } | Projection::Star | Projection::QualifiedStar(_) => None,
    }
}
