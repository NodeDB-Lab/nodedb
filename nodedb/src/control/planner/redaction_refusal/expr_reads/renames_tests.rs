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
        input_rows: Default::default(),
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

/// The planner writes a renamed column beside an open star as `COALESCE` of
/// that one column, under an internal key that holds the output name.
#[test]
fn a_coalesce_of_one_column_is_a_rename() {
    let column = || SqlExpr::Column("ssn".to_string());
    for expr in [
        SqlExpr::Coalesce(vec![column()]),
        SqlExpr::Function {
            name: "coalesce".to_string(),
            args: vec![column()],
        },
    ] {
        let mut plan = rows_of(people(), &[]);
        let PhysicalPlan::Query(QueryOp::ProviderScan {
            computed_columns, ..
        }) = &mut plan
        else {
            panic!("expected gathered rows");
        };
        *computed_columns = zerompk::to_msgpack_vec(&vec![ComputedColumn {
            alias: "\u{0}1:s".to_string(),
            expr,
        }])
        .expect("the expression encodes");
        assert_eq!(
            renames_of(&plan),
            vec![ssn_under("\u{0}1:s"), ssn_under("s")]
        );
    }
}

/// A second value can stand in for a NULL, so the result is no column.
#[test]
fn a_coalesce_of_two_values_is_an_expression() {
    let mut plan = rows_of(people(), &[]);
    let PhysicalPlan::Query(QueryOp::ProviderScan {
        computed_columns, ..
    }) = &mut plan
    else {
        panic!("expected gathered rows");
    };
    *computed_columns = zerompk::to_msgpack_vec(&vec![ComputedColumn {
        alias: "s".to_string(),
        expr: SqlExpr::Coalesce(vec![
            SqlExpr::Column("ssn".to_string()),
            SqlExpr::Column("name".to_string()),
        ]),
    }])
    .expect("the expression encodes");
    assert!(renames_of(&plan).is_empty());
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

#[test]
fn two_internal_keys_of_one_shown_name_keep_their_keys_alone() {
    let plan = rows_of(
        people(),
        &[("\u{0}0:ssn", "t.ssn"), ("\u{0}3:ssn", "r.ssn")],
    );
    let found = renames_of(&plan);
    assert!(
        found
            .iter()
            .any(|r| r.output == "\u{0}0:ssn" && r.column == "ssn"),
        "internal key \u{0}0:ssn missing: {found:?}"
    );
    assert!(
        found
            .iter()
            .any(|r| r.output == "\u{0}3:ssn" && r.column == "ssn"),
        "internal key \u{0}3:ssn missing: {found:?}"
    );
    assert!(
        !found.iter().any(|r| r.output == "ssn"),
        "the name ssn names neither column: {found:?}"
    );
}

/// One output shows the name, so the client reads the value under it.
#[test]
fn one_internal_key_keeps_its_key_and_its_shown_name() {
    let plan = rows_of(
        people(),
        &[("\u{0}0:ssn", "t.ssn"), ("\u{0}1:name", "t.name")],
    );
    let found = renames_of(&plan);
    for output in ["\u{0}0:ssn", "ssn"] {
        assert!(
            found
                .iter()
                .any(|r| r.output == output && r.column == "ssn"),
            "{output:?} missing: {found:?}"
        );
    }
}

#[test]
fn two_internal_keys_of_a_join_projection_keep_their_keys_alone() {
    let plan = PhysicalPlan::Query(QueryOp::HashJoin {
        left_collection: nodedb_types::QualifiedCollection::new(DatabaseId::DEFAULT, "people"),
        right_collection: nodedb_types::QualifiedCollection::new(DatabaseId::DEFAULT, "people"),
        left_alias: Some("t".into()),
        right_alias: Some("r".into()),
        on: vec![("t.ssn".into(), "r.ssn".into())],
        join_type: "inner".into(),
        limit: usize::MAX,
        projection: vec![
            nodedb_physical::physical_plan::JoinProjection {
                source: "t.ssn".into(),
                output: "\u{0}0:ssn".into(),
            },
            nodedb_physical::physical_plan::JoinProjection {
                source: "r.ssn".into(),
                output: "\u{0}3:ssn".into(),
            },
        ],
        computed_projection: Vec::new(),
        join_filters: Vec::new(),
        post_filters: Vec::new(),
        left_input: None,
        right_input: None,
        left_bitmap: None,
        right_bitmap: None,
        left_rls_filters: Vec::new(),
        right_rls_filters: Vec::new(),
        left_scan_filters: Vec::new(),
        right_scan_filters: Vec::new(),
        left_rows: Default::default(),
        right_rows: Default::default(),
    });
    let found = renames_of(&plan);
    assert!(
        found
            .iter()
            .any(|r| r.output == "\u{0}0:ssn" && r.column == "ssn"),
        "join internal key \u{0}0:ssn missing: {found:?}"
    );
    assert!(
        found
            .iter()
            .any(|r| r.output == "\u{0}3:ssn" && r.column == "ssn"),
        "join internal key \u{0}3:ssn missing: {found:?}"
    );
    assert!(
        !found.iter().any(|r| r.output == "ssn"),
        "the name ssn names neither side: {found:?}"
    );
}

/// A join inside a derived side qualifies its columns by its own alias, and
/// the outer join by the side's. A rename is known under both.
#[test]
fn a_rename_below_a_derived_join_is_known_under_both_qualifiers() {
    let join = |alias: &str, input: PhysicalPlan| {
        PhysicalPlan::Query(QueryOp::HashJoin {
            left_collection: nodedb_types::QualifiedCollection::new(DatabaseId::DEFAULT, ""),
            right_collection: nodedb_types::QualifiedCollection::new(DatabaseId::DEFAULT, "u"),
            left_alias: Some(alias.to_string()),
            right_alias: Some("u".to_string()),
            on: Vec::new(),
            join_type: "inner".into(),
            limit: 0,
            projection: Vec::new(),
            computed_projection: Vec::new(),
            join_filters: Vec::new(),
            post_filters: Vec::new(),
            left_input: Some(Box::new(input)),
            right_input: None,
            left_bitmap: None,
            right_bitmap: None,
            left_rls_filters: Vec::new(),
            right_rls_filters: Vec::new(),
            left_scan_filters: Vec::new(),
            right_scan_filters: Vec::new(),
            left_rows: Default::default(),
            right_rows: Default::default(),
        })
    };
    let plan = join("o", join("d", rows_of(people(), &[("m", "ssn")])));
    let renames = renames_of(&plan);
    assert!(renames.contains(&ssn_under("d.m")), "{renames:?}");
    assert!(renames.contains(&ssn_under("o.m")), "{renames:?}");
}
