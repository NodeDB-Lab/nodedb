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
    Projection, SqlPlan, TimeseriesScanPlan, VectorPrimaryDeletePlan, VectorPrimaryUpdatePlan,
};

use super::rekey::{RowKeys, is_lateral_hash_inner, rekey_lateral_inner};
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
        } => stored_read(collection, alias.as_deref(), projection, definitions),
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
                inner.keys.clone()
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
        // A write reads its source by output name. The other plans read no
        // input whose rows carry an output under another key.
        SqlPlan::RangeScan(_)
        | SqlPlan::SpatialScan { .. }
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
        | SqlPlan::InsertSelect { .. }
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
        | SqlPlan::Merge { .. }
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
    | SqlPlan::DocumentIndexLookup(DocumentIndexLookupPlan { projection, .. }) = plan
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
mod tests {
    use nodedb_sql::TemporalScope;
    use nodedb_sql::types::{BinaryOp, EngineType, JoinType, SortKey, SqlExpr, SqlValue};

    use super::super::key::computed_row_key;
    use super::*;

    fn bare_scan(
        collection: &str,
        alias: Option<&str>,
        projection: Vec<Projection>,
        limit: Option<usize>,
    ) -> SqlPlan {
        SqlPlan::Scan {
            collection: collection.into(),
            alias: alias.map(str::to_string),
            engine: EngineType::DocumentStrict,
            filters: Vec::new(),
            projection,
            sort_keys: Vec::new(),
            limit,
            offset: 0,
            distinct: false,
            window_functions: Vec::new(),
            temporal: TemporalScope::default(),
        }
    }

    fn col(table: Option<&str>, name: &str) -> SqlExpr {
        SqlExpr::Column {
            table: table.map(str::to_string),
            name: name.into(),
        }
    }

    #[test]
    fn semi_and_anti_joins_keep_aliased_right_join_keys() {
        for (join_type, alias, limit) in [
            (JoinType::Semi, None, Some(1)),
            (JoinType::Semi, Some("sub"), None),
            (JoinType::AntiNullAware, None, Some(1)),
        ] {
            let mut right = bare_scan(
                "w",
                alias,
                vec![Projection::Computed {
                    expr: col(None, "id"),
                    alias: "k".into(),
                }],
                limit,
            );
            if limit.is_some()
                && let SqlPlan::Scan { sort_keys, .. } = &mut right
            {
                sort_keys.push(SortKey {
                    expr: col(None, "n"),
                    ascending: false,
                    nulls_first: false,
                });
            }
            let join = SqlPlan::Join {
                left: Box::new(bare_scan("w", None, Vec::new(), None)),
                right: Box::new(right),
                on: vec![("id".into(), "k".into())],
                join_type,
                condition: None,
                limit: None,
                projection: vec![Projection::Column("id".into())],
                filters: Vec::new(),
            };
            let rekeyed = rekey_statement_output(join);
            let SqlPlan::Join { on, .. } = rekeyed else {
                unreachable!()
            };
            assert_eq!(
                on,
                vec![("id".to_string(), "k".to_string())],
                "{join_type:?} must keep right join key 'k' untouched"
            );
        }
    }

    #[test]
    fn lateral_hash_join_inner_still_rekeys_renamed_and_evaluated_entries() {
        let right = bare_scan(
            "orders",
            Some("x"),
            vec![
                Projection::Column("cust_id".into()),
                Projection::Computed {
                    expr: col(None, "amount"),
                    alias: "a".into(),
                },
                Projection::Computed {
                    expr: SqlExpr::BinaryOp {
                        left: Box::new(col(None, "amount")),
                        op: BinaryOp::Mul,
                        right: Box::new(SqlExpr::Literal(SqlValue::Int(2))),
                    },
                    alias: "dbl".into(),
                },
            ],
            None,
        );
        let join = SqlPlan::Join {
            left: Box::new(bare_scan("users", Some("u"), Vec::new(), None)),
            right: Box::new(right),
            on: vec![("u.id".into(), "cust_id".into())],
            join_type: JoinType::Inner,
            condition: None,
            limit: None,
            projection: vec![
                Projection::Column("x.a".into()),
                Projection::Column("x.dbl".into()),
            ],
            filters: Vec::new(),
        };
        let rekeyed = rekey_statement_output(join);
        let expected_dbl_key = computed_row_key(2, "dbl");
        let SqlPlan::Join {
            right,
            on,
            projection,
            ..
        } = rekeyed
        else {
            unreachable!()
        };
        assert_eq!(on, vec![("u.id".to_string(), "cust_id".to_string())]);
        let SqlPlan::Scan {
            projection: inner_proj,
            ..
        } = right.as_ref()
        else {
            unreachable!()
        };
        assert!(matches!(
            &inner_proj[2],
            Projection::Computed { alias, .. } if *alias == expected_dbl_key
        ));
        assert!(matches!(
            &projection[0],
            Projection::Computed {
                expr: SqlExpr::Column { table: Some(t), name },
                alias,
            } if t == "x" && name == "amount" && alias == "a"
        ));
        assert!(matches!(
            &projection[1],
            Projection::Computed {
                expr: SqlExpr::Column { table: Some(t), name },
                alias,
            } if t == "x" && *name == expected_dbl_key && alias == "dbl"
        ));
    }

    #[test]
    fn join_with_duplicate_computed_aliases_rekeys_each_entry() {
        let join = SqlPlan::Join {
            left: Box::new(SqlPlan::ConstantResult {
                columns: Vec::new(),
                values: Vec::new(),
                cast_types: Vec::new(),
                volatile: false,
            }),
            right: Box::new(bare_scan("items", None, Vec::new(), None)),
            on: Vec::new(),
            join_type: JoinType::ScalarCross,
            condition: None,
            limit: None,
            projection: vec![
                Projection::Computed {
                    expr: SqlExpr::Literal(SqlValue::Bool(true)),
                    alias: "exists".into(),
                },
                Projection::Computed {
                    expr: SqlExpr::Literal(SqlValue::Bool(false)),
                    alias: "exists".into(),
                },
            ],
            filters: Vec::new(),
        };
        let rekeyed = rekey_statement_output(join);
        let SqlPlan::Join { projection, .. } = rekeyed else {
            unreachable!()
        };
        assert!(matches!(
            &projection[0],
            Projection::Computed { alias, .. } if *alias == computed_row_key(0, "exists")
        ));
        assert!(matches!(
            &projection[1],
            Projection::Computed { alias, .. } if *alias == computed_row_key(1, "exists")
        ));
    }
}
