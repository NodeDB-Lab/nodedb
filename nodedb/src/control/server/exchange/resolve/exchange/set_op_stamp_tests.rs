use std::sync::Arc;

use nodedb_types::DatabaseId;

use super::*;
use crate::bridge::expr_eval::SqlExpr;
use crate::control::security::catalog::sequence_types::StoredSequence;
use crate::control::security::redaction::{RedactionMode, RedactionPolicy, RedactionRule};
use crate::control::sequence::{SequenceRegistry, SessionSequenceValues};

const TENANT: TenantId = TenantId::new(1);
const DB: DatabaseId = DatabaseId::DEFAULT;

fn store_masking_email() -> RedactionStore {
    let store = RedactionStore::new();
    store.create_policy(RedactionPolicy {
        name: "users_support_email".to_string(),
        tenant_id: TENANT.as_u64(),
        collection: "users".to_string(),
        display_collection: "users".to_string(),
        for_role: "support".to_string(),
        rules: vec![RedactionRule {
            field: "email".to_string(),
            mode: RedactionMode::Mask("***".to_string()),
        }],
    });
    store
}

fn registry_with_s() -> SequenceRegistry {
    let registry = SequenceRegistry::new();
    registry
        .create(StoredSequence::new(
            DB.as_u64(),
            TENANT.as_u64(),
            "s".to_string(),
            "alice".to_string(),
        ))
        .expect("create sequence");
    registry
}

fn accessor(name: &str) -> SqlExpr {
    SqlExpr::Function {
        name: name.to_string(),
        args: vec![SqlExpr::Literal(Value::String("s".to_string()))],
    }
}

fn column(alias: &str, expr: SqlExpr) -> CpComputedColumn {
    CpComputedColumn {
        alias: alias.to_string(),
        expr,
    }
}

fn user_row() -> ShapedRow {
    let mut row = ShapedRow::new();
    row.insert("email".to_string(), Value::String("a@x.com".to_string()));
    row
}

fn masking<'a>(store: &'a RedactionStore, roles: &'a [String]) -> BranchMasking<'a> {
    BranchMasking {
        store,
        tenant_id: TENANT,
        roles,
    }
}

fn users() -> BranchSources {
    BranchSources {
        collections: vec![(String::new(), "users".to_string())],
        renames: Vec::new(),
    }
}

fn evaluate(
    masking: &BranchMasking<'_>,
    rows: &mut [ShapedRow],
    columns: &[CpComputedColumn],
    access: &dyn SequenceAccess,
) -> crate::Result<()> {
    masking.evaluate(
        rows,
        columns,
        &users(),
        access,
        &nodedb_crs::CrsContext::builtin_only(),
    )
}

/// A computed column reads the masked value, and the stored cell is
/// masked too, as in a plain SELECT.
#[test]
fn a_computed_column_reads_the_masked_value() {
    let store = store_masking_email();
    let registry = registry_with_s();
    let access = SessionSequenceAccess::new(&registry, None, DB, TENANT);
    let roles = vec!["support".to_string()];
    let mut rows = vec![user_row()];
    evaluate(
        &masking(&store, &roles),
        &mut rows,
        &[column("e", SqlExpr::Column("email".to_string()))],
        &access,
    )
    .expect("evaluate");
    assert_eq!(rows[0]["e"], Value::String("***".to_string()));
    assert_eq!(rows[0]["email"], Value::String("***".to_string()));
}

/// A computed alias named like a redacted stored field is written after
/// the mask, so it keeps its computed value, as in a plain SELECT.
#[test]
fn a_computed_alias_named_like_a_redacted_field_is_not_masked() {
    let store = store_masking_email();
    let registry = registry_with_s();
    let access = SessionSequenceAccess::new(&registry, None, DB, TENANT);
    let roles = vec!["support".to_string()];
    let mut rows = vec![user_row()];
    evaluate(
        &masking(&store, &roles),
        &mut rows,
        &[column("email", accessor("nextval"))],
        &access,
    )
    .expect("evaluate");
    assert_eq!(rows[0]["email"], Value::Integer(1));
}

/// A role no policy names reads the stored value.
#[test]
fn a_role_without_a_rule_reads_the_stored_value() {
    let store = store_masking_email();
    let registry = registry_with_s();
    let access = SessionSequenceAccess::new(&registry, None, DB, TENANT);
    let roles = vec!["analyst".to_string()];
    let mut rows = vec![user_row()];
    evaluate(
        &masking(&store, &roles),
        &mut rows,
        &[column("e", SqlExpr::Column("email".to_string()))],
        &access,
    )
    .expect("evaluate");
    assert_eq!(rows[0]["e"], Value::String("a@x.com".to_string()));
    assert_eq!(rows[0]["email"], Value::String("a@x.com".to_string()));
}

/// A read for no user masks nothing, as every read for no user.
#[test]
fn no_roles_mask_nothing() {
    let store = store_masking_email();
    let registry = registry_with_s();
    let access = SessionSequenceAccess::new(&registry, None, DB, TENANT);
    let mut rows = vec![user_row()];
    evaluate(
        &masking(&store, &[]),
        &mut rows,
        &[column("e", SqlExpr::Column("email".to_string()))],
        &access,
    )
    .expect("evaluate");
    assert_eq!(rows[0]["e"], Value::String("a@x.com".to_string()));
}

/// A branch's `nextval` records into the session map, so a later branch
/// and a later statement read it through `currval`.
#[test]
fn nextval_in_one_branch_is_currval_in_the_next_and_in_the_session() {
    let store = RedactionStore::new();
    let registry = registry_with_s();
    let session = Arc::new(SessionSequenceValues::new());
    let access = SessionSequenceAccess::new(&registry, Some(Arc::clone(&session)), DB, TENANT);

    let mut first = vec![user_row()];
    evaluate(
        &masking(&store, &[]),
        &mut first,
        &[column("v", accessor("nextval"))],
        &access,
    )
    .expect("nextval branch");
    let mut second = vec![user_row()];
    evaluate(
        &masking(&store, &[]),
        &mut second,
        &[column("v", accessor("currval"))],
        &access,
    )
    .expect("currval branch");

    assert_eq!(first[0]["v"], second[0]["v"]);
    let Value::Integer(drawn) = &first[0]["v"] else {
        panic!("nextval must stamp an integer");
    };
    assert_eq!(
        session.last(DB.as_u64(), TENANT.as_u64(), "s"),
        Some(*drawn)
    );
}

/// `currval` before any `nextval` in the session keeps its own class.
#[test]
fn currval_before_nextval_is_prerequisite_state() {
    let store = RedactionStore::new();
    let registry = registry_with_s();
    let access = SessionSequenceAccess::new(
        &registry,
        Some(Arc::new(SessionSequenceValues::new())),
        DB,
        TENANT,
    );
    let mut rows = vec![user_row()];
    let err = evaluate(
        &masking(&store, &[]),
        &mut rows,
        &[column("v", accessor("currval"))],
        &access,
    )
    .expect_err("must fail");
    assert!(matches!(
        err,
        crate::Error::ObjectNotInPrerequisiteState { .. }
    ));
}

/// A later branch's cells take the output keys by position, and the
/// row keeps no other column.
#[test]
fn a_branch_row_takes_the_output_keys_by_position() {
    let mut row = ShapedRow::new();
    row.insert("id".to_string(), Value::Integer(1));
    row.insert("name".to_string(), Value::String("ali".to_string()));
    row.insert("currval('s')".to_string(), Value::Integer(7));
    let branch = vec!["currval('s')".to_string(), "t.name".to_string()];
    let output = vec!["v".to_string(), "label".to_string()];
    let projected = Positions {
        branch: &branch,
        output: &output,
    }
    .project(&row);
    assert_eq!(projected.len(), 2);
    assert_eq!(projected["v"], Value::Integer(7));
    assert_eq!(projected["label"], Value::String("ali".to_string()));
}

/// A position the row does not hold projects as `NULL`.
#[test]
fn a_missing_cell_projects_as_null() {
    let branch = vec!["absent".to_string()];
    let output = vec!["v".to_string()];
    let projected = Positions {
        branch: &branch,
        output: &output,
    }
    .project(&ShapedRow::new());
    assert_eq!(projected["v"], Value::Null);
}
