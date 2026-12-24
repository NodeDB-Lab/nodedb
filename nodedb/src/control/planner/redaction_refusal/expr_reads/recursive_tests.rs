// SPDX-License-Identifier: BUSL-1.1

use super::*;

fn column(alias: &str, field: &str) -> ComputedColumn {
    ComputedColumn {
        alias: alias.into(),
        expr: SqlExpr::Column(field.into()),
    }
}

fn bytes(columns: Vec<ComputedColumn>) -> Vec<u8> {
    zerompk::to_msgpack_vec(&columns).expect("encode columns")
}

/// `SELECT id, name AS v, ssn AS w` then `SELECT e.id, r.w, r.v`.
fn swapping_step() -> RecursiveStep {
    RecursiveStep {
        collection_alias: "e".into(),
        working_alias: "r".into(),
        filters: Vec::new(),
        base_columns: bytes(vec![
            column("id", "id"),
            column("v", "name"),
            column("w", "ssn"),
        ]),
        step_columns: bytes(vec![
            column("id", "e.id"),
            column("v", "r.w"),
            column("w", "r.v"),
        ]),
    }
}

fn reads_of(step: &RecursiveStep, link: &(String, String), distinct: bool) -> NodeReads {
    let mut out = NodeReads::default();
    reads(
        RecursionParts {
            base_filters: &[],
            recursive_filters: &[],
            join_link: Some(link),
            step,
            distinct,
        },
        &mut out,
    )
    .expect("reads");
    out
}

/// Column `v` holds `ssn` from the second step on. Wrong value: `v` lists
/// `name` alone, and the reader sees the stored `ssn` under `v`.
/// Mutation: drop the loop over `passed` in `Origins::of`.
#[test]
fn a_column_the_step_passes_on_carries_every_origin() {
    let link = ("parent".to_string(), "id".to_string());
    let out = reads_of(&swapping_step(), &link, false);
    for output in ["v", "w"] {
        for origin in ["name", "ssn"] {
            assert!(
                out.renames.contains(&(output.into(), origin.into())),
                "{output} holds {origin}: {:?}",
                out.renames
            );
        }
    }
}

/// A link on a CTE column reads the stored column behind it. Wrong value: a
/// read of `w`, which no redaction rule names.
/// Mutation: pass `working_field` to `out.field` as written.
#[test]
fn a_link_on_a_renamed_column_reads_the_stored_column() {
    let link = ("parent".to_string(), "w".to_string());
    let out = reads_of(&swapping_step(), &link, false);
    assert!(out.reads.contains(&("ssn".into(), Clause::JoinKey)));
}

/// UNION compares the stored values of the output columns.
/// Mutation: drop the `parts.distinct` branch.
#[test]
fn a_union_reads_each_output_column() {
    let link = ("parent".to_string(), "id".to_string());
    let distinct = ("ssn".to_string(), Clause::Distinct);
    assert!(
        reads_of(&swapping_step(), &link, true)
            .reads
            .contains(&distinct)
    );
    assert!(
        !reads_of(&swapping_step(), &link, false)
            .reads
            .contains(&distinct)
    );
}

/// An expression over a CTE column reads the stored column behind it.
/// Mutation: extend `out.reads` with `joined.reads` as collected.
#[test]
fn an_expression_over_a_cte_column_reads_the_stored_column() {
    let mut step = swapping_step();
    step.step_columns = bytes(vec![
        column("id", "e.id"),
        column("v", "e.name"),
        ComputedColumn {
            alias: "w".into(),
            expr: SqlExpr::Function {
                name: "upper".into(),
                args: vec![SqlExpr::Column("r.w".into())],
            },
        },
    ]);
    let link = ("parent".to_string(), "id".to_string());
    let out = reads_of(&step, &link, false);
    assert!(out.reads.contains(&("ssn".into(), Clause::Computed)));
}
