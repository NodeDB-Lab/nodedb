// SPDX-License-Identifier: BUSL-1.1

//! Rekey every read plan of a statement, and point each reader at the keys.
//!
//! Beside a star, a computed entry and a stored column can share one name:
//! `SELECT b + 1 AS a, * FROM t` returns a computed `a` and the stored `a`.
//! A computed value written into the row under its alias replaces the stored
//! cell. So beside a star, every evaluated entry writes under its own
//! internal key, at every level of the statement.
//!
//! The walk runs bottom up. Each plan returns the output names its rows
//! carry under another key. The plan that reads it renames each reference
//! to such a name, so it reads the key:
//!
//! - A post-processor or an aggregate reads its one input.
//! - A join or a LATERAL join reads each side under the side's qualifier.
//! - A plan inside a CTE statement reads each definition under its name.
//!
//! A renamed LATERAL inner column (`SELECT r.id AS eid`) carries its value
//! under its source column, and its readers point there the same way. A
//! write keeps its source's aliases, because the write reads them by name.

use nodedb_sql::types::{
    CtePlan, DocumentIndexLookupPlan, LateralLoopPlan, LateralOnSubquery, LateralTopKPlan,
    Projection, RangeScanPlan, SqlPlan, TimeseriesScanPlan, VectorPrimaryDeletePlan,
    VectorPrimaryUpdatePlan,
};

use super::rekey::{RowKeys, is_lateral_hash_inner, is_merged_body, rekey_lateral_inner};
use super::rename::{Renamer, Source};
use super::sites::Sites;

/// A statement's plan with each computed entry beside a star writing under
/// its own key, and each reader of that entry reading the key.
pub fn rekey_statement_output(mut plan: SqlPlan) -> SqlPlan {
    walk(&mut plan, &[]);
    plan
}

/// The output keys a CTE definition's rows carry, by definition name.
#[derive(Clone)]
struct Definition {
    name: String,
    keys: RowKeys,
}

/// What a walked plan exposes to its reader.
#[derive(Default)]
struct Walked {
    /// Each output name the rows carry under another key.
    keys: RowKeys,
    /// The relation names the plan reads.
    sources: Vec<String>,
}

/// What a plan's children expose to the plan.
#[derive(Default)]
struct Children {
    /// The keys each input carries, under the qualifier it is read by.
    /// `None` reads the one input of a post-processor or an aggregate.
    inputs: Vec<(Option<String>, RowKeys)>,
    /// The relation names the plan reads.
    sources: Vec<String>,
    /// Keys the plan's rows carry because its star passes them through.
    passed: RowKeys,
}

/// Walk `plan` bottom up. `definitions` are the CTE definitions in scope.
fn walk(plan: &mut SqlPlan, definitions: &[Definition]) -> Walked {
    let children = walk_children(plan, definitions);
    let mut sites = Sites::of(plan);
    for (qualifier, keys) in &children.inputs {
        sites.rename(&Renamer {
            source: qualifier.as_deref().map_or(Source::Only, Source::Named),
            keys,
        });
    }
    for definition in definitions {
        if children.sources.contains(&definition.name) {
            sites.rename(&Renamer {
                source: Source::Named(&definition.name),
                keys: &definition.keys,
            });
        }
    }
    let mut keys = sites.rekey();
    keys.extend(children.passed);
    Walked {
        keys,
        sources: children.sources,
    }
}

/// Walk each ON subquery plan of a LATERAL join on its own. Its rows reach
/// only the join's tests, so they expose nothing to the join.
fn walk_on_subqueries(on_subqueries: &mut [LateralOnSubquery], definitions: &[Definition]) {
    for on in on_subqueries {
        walk(&mut on.plan, definitions);
    }
}

/// Walk the children of `plan` and collect what they expose to it.
fn walk_children(plan: &mut SqlPlan, definitions: &[Definition]) -> Children {
    match plan {
        SqlPlan::Scan {
            collection,
            alias,
            projection,
            ..
        }
        | SqlPlan::DocumentIndexLookup(DocumentIndexLookupPlan {
            collection,
            alias,
            projection,
            ..
        })
        | SqlPlan::PointGet {
            collection,
            alias,
            projection,
            ..
        }
        | SqlPlan::RangeScan(RangeScanPlan {
            collection,
            alias,
            projection,
            ..
        }) => stored_read(collection, alias.as_deref(), projection, definitions),
        SqlPlan::TimeseriesScan(TimeseriesScanPlan {
            collection,
            projection,
            ..
        }) => stored_read(collection, None, projection, definitions),
        SqlPlan::Subquery {
            input, projection, ..
        } => {
            let qualifier = lateral_alias_of(input);
            let inner = walk(input, definitions);
            let passed = if passes_rows(projection) {
                let mut keys = inner.keys.clone();
                // A tail that names its merged-row keys writes each entry it
                // lists under the entry's own name.
                if is_merged_body(input) && !holds_whole_star(projection) {
                    keys.retain(|(output, _)| !lists_output(projection, output));
                }
                keys
            } else {
                RowKeys::new()
            };
            Children {
                inputs: vec![(qualifier, inner.keys)],
                sources: inner.sources,
                passed,
            }
        }
        SqlPlan::Aggregate { input, .. } => {
            let qualifier = lateral_alias_of(input);
            let inner = walk(input, definitions);
            Children {
                inputs: vec![(qualifier, inner.keys)],
                sources: inner.sources,
                passed: RowKeys::new(),
            }
        }
        // A join that keeps every merged field passes its sides' keys to a
        // tail over it.
        SqlPlan::Join {
            join_type,
            left,
            right,
            projection,
            ..
        } => {
            let mut children = Children::default();
            let right_is_lateral = is_lateral_hash_inner(*join_type, right);
            for (side, lateral_inner) in [(left, false), (right, right_is_lateral)] {
                let side = side_of(side, definitions, lateral_inner);
                children.sources.extend(side.walked.sources);
                if passes_rows(projection) {
                    children.passed.extend(side.walked.keys.iter().cloned());
                }
                children.inputs.push((side.qualifier, side.walked.keys));
            }
            children
        }
        // A LATERAL join's rows carry each inner output under the key its
        // entry reads or writes, whatever its SELECT list keeps. A tail or
        // an aggregate over the join reads them there too.
        SqlPlan::LateralTopK(LateralTopKPlan {
            outer,
            outer_alias,
            inner_collection,
            inner_projection,
            lateral_alias,
            on_subqueries,
            ..
        }) => {
            walk_on_subqueries(on_subqueries, definitions);
            let mut children = lateral_outer(outer, outer_alias.as_deref(), definitions);
            children.sources.push(inner_collection.clone());
            children.sources.push(lateral_alias.clone());
            let keys = rekey_lateral_inner(inner_projection);
            children.passed = keys.clone();
            children.inputs.push((Some(lateral_alias.clone()), keys));
            children
        }
        SqlPlan::LateralLoop(LateralLoopPlan {
            outer,
            outer_alias,
            inner,
            lateral_alias,
            on_subqueries,
            ..
        }) => {
            walk_on_subqueries(on_subqueries, definitions);
            let mut children = lateral_outer(outer, outer_alias.as_deref(), definitions);
            children.sources.push(lateral_alias.clone());
            let keys = rekey_lateral_inner(read_projection_mut(inner));
            children.passed = keys.clone();
            children.inputs.push((Some(lateral_alias.clone()), keys));
            children
        }
        SqlPlan::Cte(CtePlan {
            definitions: bodies,
            outer,
        }) => {
            let mut scope = definitions.to_vec();
            for (name, body) in bodies.iter_mut() {
                let keys = walk(body, &scope).keys;
                scope.push(Definition {
                    name: name.clone(),
                    keys,
                });
            }
            let outer = walk(outer, &scope);
            Children {
                inputs: Vec::new(),
                sources: outer.sources,
                passed: outer.keys,
            }
        }
        SqlPlan::Union { inputs, .. } => {
            let mut children = Children::default();
            for (index, input) in inputs.iter_mut().enumerate() {
                let walked = walk(input, definitions);
                children.sources.extend(walked.sources);
                // The first branch names the output columns.
                if index == 0 {
                    children.passed = walked.keys;
                }
            }
            children
        }
        SqlPlan::Intersect { left, right, .. } | SqlPlan::Except { left, right, .. } => {
            let left = walk(left, definitions);
            let right = walk(right, definitions);
            let mut sources = left.sources;
            sources.extend(right.sources);
            Children {
                inputs: Vec::new(),
                sources,
                passed: left.keys,
            }
        }
        SqlPlan::Update {
            selection_query, ..
        }
        | SqlPlan::Delete {
            selection_query, ..
        }
        | SqlPlan::VectorPrimaryDelete(VectorPrimaryDeletePlan {
            selection_query, ..
        })
        | SqlPlan::VectorPrimaryUpdate(VectorPrimaryUpdatePlan {
            selection_query, ..
        }) => {
            if let Some(sel) = selection_query.as_mut() {
                walk(&mut sel.query, definitions);
            }
            Children::default()
        }
        // A write reads its source by output name. The source rekeys its own
        // relations, as the same query does when a client reads it.
        SqlPlan::Merge(merge) => {
            walk(&mut merge.source, definitions);
            Children::default()
        }
        SqlPlan::InsertSelect { source, .. } => {
            walk(source, definitions);
            Children::default()
        }
        // The other plans read no input whose rows carry an output under
        // another key.
        SqlPlan::SpatialScan { .. }
        | SqlPlan::VectorSearch { .. }
        | SqlPlan::MultiVectorSearch { .. }
        | SqlPlan::SparseSearch { .. }
        | SqlPlan::TextSearch(_)
        | SqlPlan::HybridSearch(_)
        | SqlPlan::HybridSearchTriple(_)
        | SqlPlan::RecursiveScan(_)
        | SqlPlan::ConstantResult { .. }
        | SqlPlan::Insert { .. }
        | SqlPlan::KvInsert { .. }
        | SqlPlan::Upsert { .. }
        | SqlPlan::UpdateFrom { .. }
        | SqlPlan::Truncate { .. }
        | SqlPlan::VectorPrimaryTruncate { .. }
        | SqlPlan::TimeseriesIngest { .. }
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
        | SqlPlan::VectorPrimaryInsert { .. }
        | SqlPlan::CreateIndex { .. }
        | SqlPlan::DropIndex { .. } => Children::default(),
    }
}

/// A read of the stored or CTE relation `collection`. A star over a CTE
/// definition passes the keys its body's rows carry.
fn stored_read(
    collection: &str,
    alias: Option<&str>,
    projection: &[Projection],
    definitions: &[Definition],
) -> Children {
    let mut sources = vec![collection.to_string()];
    sources.extend(alias.map(str::to_string));
    let passed = match definitions.iter().rev().find(|d| d.name == collection) {
        Some(definition) if passes_rows(projection) => definition.keys.clone(),
        Some(_) | None => RowKeys::new(),
    };
    Children {
        inputs: Vec::new(),
        sources,
        passed,
    }
}

/// True when `projection` passes every column of its input: it is empty or
/// holds a star.
fn passes_rows(projection: &[Projection]) -> bool {
    projection.is_empty()
        || projection
            .iter()
            .any(|p| matches!(p, Projection::Star | Projection::QualifiedStar(_)))
}

/// True when `projection` keeps every key of its input's rows.
fn holds_whole_star(projection: &[Projection]) -> bool {
    projection.is_empty() || projection.iter().any(|p| matches!(p, Projection::Star))
}

/// True when an entry of `projection` other than a star shows `output`.
fn lists_output(projection: &[Projection], output: &str) -> bool {
    projection.iter().any(|entry| match entry {
        Projection::Column(name) => name.rsplit('.').next() == Some(output),
        Projection::Computed { alias, .. } | Projection::CpComputed { alias, .. } => {
            alias == output
        }
        Projection::Star | Projection::QualifiedStar(_) => false,
    })
}

/// One side of a join, walked, with the qualifier its keys carry in a
/// merged row.
struct Side {
    walked: Walked,
    qualifier: Option<String>,
}

/// Walk one join side. A stored read qualifies its keys by its alias, else
/// its collection name. Only a LATERAL hash-join inner side rekeys its own
/// SELECT list so its stored fields survive under their names.
fn side_of(plan: &mut SqlPlan, definitions: &[Definition], lateral_inner: bool) -> Side {
    let mut walked = walk(plan, definitions);
    let qualifier = if let SqlPlan::Scan {
        collection,
        alias,
        projection,
        ..
    } = plan
    {
        if lateral_inner {
            walked.keys.extend(rekey_lateral_inner(projection));
        }
        Some(alias.clone().unwrap_or_else(|| collection.clone()))
    } else if let SqlPlan::PointGet {
        collection, alias, ..
    }
    | SqlPlan::DocumentIndexLookup(DocumentIndexLookupPlan {
        collection, alias, ..
    })
    | SqlPlan::RangeScan(RangeScanPlan {
        collection, alias, ..
    }) = plan
    {
        Some(alias.clone().unwrap_or_else(|| collection.clone()))
    } else {
        None
    };
    Side { walked, qualifier }
}

/// The children of a LATERAL join's outer side, read under `outer_alias`,
/// else under the outer side's own qualifier.
fn lateral_outer(
    outer: &mut SqlPlan,
    outer_alias: Option<&str>,
    definitions: &[Definition],
) -> Children {
    let side = side_of(outer, definitions, false);
    let qualifier = outer_alias.map(str::to_string).or(side.qualifier);
    Children {
        inputs: vec![(qualifier, side.walked.keys)],
        sources: side.walked.sources,
        passed: RowKeys::new(),
    }
}

/// The SELECT list of a stored read, empty for any other plan.
fn read_projection_mut(plan: &mut SqlPlan) -> &mut [Projection] {
    if let SqlPlan::Scan { projection, .. }
    | SqlPlan::PointGet { projection, .. }
    | SqlPlan::DocumentIndexLookup(DocumentIndexLookupPlan { projection, .. })
    | SqlPlan::RangeScan(RangeScanPlan { projection, .. }) = plan
    {
        projection
    } else {
        &mut []
    }
}

/// The qualifier a LATERAL join's inner fields read under, when `plan` is
/// one. A tail or an aggregate over it reads those fields by that name.
fn lateral_alias_of(plan: &SqlPlan) -> Option<String> {
    if let SqlPlan::LateralTopK(LateralTopKPlan { lateral_alias, .. })
    | SqlPlan::LateralLoop(LateralLoopPlan { lateral_alias, .. }) = plan
    {
        Some(lateral_alias.clone())
    } else {
        None
    }
}

#[cfg(test)]
#[path = "walk_tests.rs"]
mod tests;
