// SPDX-License-Identifier: BUSL-1.1

use nodedb_physical::physical_plan::{GatheredSource, QueryOp, RenamedColumn, SetOpKind};
use nodedb_query::expr::SqlExpr;
use nodedb_types::DatabaseId;

use super::*;
use crate::bridge::expr_eval::ComputedColumn;

fn rows_of(sources: Vec<GatheredSource>, renames: &[(&str, &str)]) -> PhysicalPlan {
    let computed: Vec<ComputedColumn> = renames
        .iter()
        .map(|(alias, column)| ComputedColumn {
            alias: (*alias).to_string(),
            expr: SqlExpr::Column((*column).to_string()),
        })
        .collect();
    PhysicalPlan::Query(QueryOp::ProviderScan {
        provider: None,
        rows: Vec::new(),
        sources,
        spill_path: None,
        projection: Vec::new(),
        filters: Vec::new(),
        rls_filters: Vec::new(),
        computed_columns: zerompk::to_msgpack_vec(&computed).expect("encode computed columns"),
        window_functions: Vec::new(),
        sort_keys: Vec::new(),
        limit: None,
        offset: 0,
        distinct: false,
        system_time: nodedb_types::SystemTimeScope::Current,
    })
}

fn tail(input: PhysicalPlan, renames: &[(&str, &str)]) -> PhysicalPlan {
    let PhysicalPlan::Query(QueryOp::ProviderScan {
        computed_columns, ..
    }) = rows_of(Vec::new(), renames)
    else {
        unreachable!("rows_of builds a provider scan")
    };
    PhysicalPlan::Query(QueryOp::PostProcess {
        input: Box::new(input),
        filters: Vec::new(),
        projection: Vec::new(),
        computed_columns,
        window_functions: Vec::new(),
        sort_keys: Vec::new(),
        limit: None,
        offset: 0,
        distinct: false,
    })
}

fn people() -> Vec<GatheredSource> {
    vec![GatheredSource::Collection("people".into())]
}

fn ssn_under(output: &str) -> RenamedColumn {
    RenamedColumn {
        output: output.into(),
        collection: "people".into(),
        column: "ssn".into(),
    }
}

fn renames_of(plan: &PhysicalPlan) -> Vec<RenamedColumn> {
    renamed_columns(plan, DatabaseId::DEFAULT).expect("the expressions decode")
}

#[test]
fn a_rename_names_its_stored_column() {
    assert_eq!(
        renames_of(&rows_of(people(), &[("s", "ssn"), ("name", "name")])),
        vec![ssn_under("s")]
    );
}

#[test]
fn a_rename_of_a_rename_names_the_stored_column() {
    let plan = tail(rows_of(people(), &[("s", "ssn")]), &[("k", "s")]);
    assert!(renames_of(&plan).contains(&ssn_under("k")));
}

#[test]
fn gathered_rows_keep_the_renames_of_their_child() {
    let mut sources = people();
    sources.push(GatheredSource::Renamed(ssn_under("s")));
    let plan = tail(rows_of(sources, &[]), &[("k", "s")]);
    let renames = renames_of(&plan);
    assert!(renames.contains(&ssn_under("s")));
    assert!(renames.contains(&ssn_under("k")));
}

#[test]
fn a_set_operation_adds_no_rename_of_its_branches() {
    let branch = rows_of(people(), &[("s", "ssn")]);
    let plan = PhysicalPlan::Query(QueryOp::SetOp {
        inputs: vec![branch.clone(), branch],
        op: SetOpKind::UnionAll,
        columns: Vec::new(),
        computed: Vec::new(),
    });
    assert_eq!(renames_of(&plan), Vec::new());
}
