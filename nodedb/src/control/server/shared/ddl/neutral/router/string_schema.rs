// SPDX-License-Identifier: BUSL-1.1

//! String-recognized schema DDL arms: procedures, functions, constraints,
//! permission trees, period locks, and typeguards.

use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::state::SharedState;
use crate::types::DatabaseId;

use super::super::super::result::{DdlError, DdlResult};
use super::super::constraint;
use super::super::function;
use super::super::period_lock;
use super::super::permission_tree;
use super::super::procedure;
use super::super::typeguard;
use super::read_only::read_only_ddl_error;
use super::route_tokens::{RouteTokens, mentions};
use super::sync_wait;

enum Arm {
    CreateProcedure,
    DropProcedure,
    ShowProcedures,
    CallProcedure,
    CreateAggregateFunction,
    CreateFunction,
    DropFunction,
    AlterFunction,
    ShowFunctions,
    AlterCollection(AlterCollectionArm),
    ShowConstraints,
    DropConstraint,
    CreateTypeguard,
    AlterTypeguard,
    DropTypeguard,
    ValidateTypeguard,
    ShowTypeguard,
    ShowTypeguards,
}

fn classify(sql: &str, upper: &str) -> Option<Arm> {
    if upper.starts_with("CREATE OR REPLACE PROCEDURE ") || upper.starts_with("CREATE PROCEDURE ") {
        return Some(Arm::CreateProcedure);
    }
    if upper.starts_with("DROP PROCEDURE ") {
        return Some(Arm::DropProcedure);
    }
    if upper == "SHOW PROCEDURES" || upper.starts_with("SHOW PROCEDURES") {
        return Some(Arm::ShowProcedures);
    }
    if upper.starts_with("CALL ") {
        return Some(Arm::CallProcedure);
    }
    if upper.starts_with("CREATE OR REPLACE AGGREGATE FUNCTION ")
        || upper.starts_with("CREATE AGGREGATE FUNCTION ")
    {
        return Some(Arm::CreateAggregateFunction);
    }
    if upper.starts_with("CREATE OR REPLACE FUNCTION ") || upper.starts_with("CREATE FUNCTION ") {
        return Some(Arm::CreateFunction);
    }
    if upper.starts_with("DROP FUNCTION ") {
        return Some(Arm::DropFunction);
    }
    if upper.starts_with("ALTER FUNCTION ") {
        return Some(Arm::AlterFunction);
    }
    if upper == "SHOW FUNCTIONS" || upper.starts_with("SHOW FUNCTIONS") {
        return Some(Arm::ShowFunctions);
    }
    if let Some(arm) = alter_collection_arm(sql) {
        return Some(Arm::AlterCollection(arm));
    }
    if upper.starts_with("SHOW CONSTRAINTS ON ") {
        return Some(Arm::ShowConstraints);
    }
    if upper.starts_with("DROP CONSTRAINT ") {
        return Some(Arm::DropConstraint);
    }
    if upper.starts_with("CREATE TYPEGUARD ") || upper.starts_with("CREATE OR REPLACE TYPEGUARD ") {
        return Some(Arm::CreateTypeguard);
    }
    if upper.starts_with("ALTER TYPEGUARD ") {
        return Some(Arm::AlterTypeguard);
    }
    if upper.starts_with("DROP TYPEGUARD ") {
        return Some(Arm::DropTypeguard);
    }
    if upper.starts_with("VALIDATE TYPEGUARD ON ") {
        return Some(Arm::ValidateTypeguard);
    }
    if upper.starts_with("SHOW TYPEGUARD ON ") {
        return Some(Arm::ShowTypeguard);
    }
    if upper == "SHOW TYPEGUARDS" || upper.starts_with("SHOW TYPEGUARDS") {
        return Some(Arm::ShowTypeguards);
    }
    None
}

fn read_only_command(arm: &Arm) -> Option<&'static str> {
    match arm {
        Arm::CreateProcedure => Some("CREATE PROCEDURE"),
        Arm::DropProcedure => Some("DROP PROCEDURE"),
        Arm::CreateAggregateFunction | Arm::CreateFunction => Some("CREATE FUNCTION"),
        Arm::DropFunction => Some("DROP FUNCTION"),
        Arm::AlterFunction => Some("ALTER FUNCTION"),
        Arm::AlterCollection(_) => Some("ALTER TABLE"),
        Arm::DropConstraint => Some("DROP CONSTRAINT"),
        Arm::CreateTypeguard => Some("CREATE TYPEGUARD"),
        Arm::AlterTypeguard => Some("ALTER TYPEGUARD"),
        Arm::DropTypeguard => Some("DROP TYPEGUARD"),
        Arm::ShowProcedures
        | Arm::CallProcedure
        | Arm::ShowFunctions
        | Arm::ShowConstraints
        | Arm::ValidateTypeguard
        | Arm::ShowTypeguard
        | Arm::ShowTypeguards => None,
    }
}

pub(super) fn recognizes(sql: &str, upper: &str) -> bool {
    classify(sql, upper).is_some()
}

pub(super) async fn try_string(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    sql: &str,
    upper: &str,
    database_id: DatabaseId,
    read_only: bool,
) -> Option<Result<Vec<DdlResult>, DdlError>> {
    let arm = classify(sql, upper)?;
    if read_only && let Some(cmd) = read_only_command(&arm) {
        return Some(Err(read_only_ddl_error(cmd)));
    }
    Some(match arm {
        Arm::CreateProcedure => {
            procedure::create_procedure(state, identity, database_id, sql).await
        }
        Arm::DropProcedure => {
            let parts: Vec<&str> = sql.split_whitespace().collect();
            procedure::drop_procedure(state, identity, database_id, &parts).await
        }
        Arm::ShowProcedures => procedure::show_procedures(state, identity, database_id),
        Arm::CallProcedure => {
            // A body commits in its own system transaction; wait because the catalog
            // does not track whether a body writes.
            let result =
                procedure::call_procedure(state, identity, database_id, sql, read_only).await;
            sync_wait::confirmed(state, database_id, result).await
        }
        Arm::CreateAggregateFunction => {
            function::create_wasm_aggregate(state, identity, database_id, sql).await
        }
        Arm::CreateFunction => {
            if is_wasm_function(sql) {
                function::create_wasm_function(state, identity, database_id, sql).await
            } else {
                function::create_function(state, identity, database_id, sql).await
            }
        }
        Arm::DropFunction => {
            let parts: Vec<&str> = sql.split_whitespace().collect();
            function::drop_function(state, identity, database_id, &parts).await
        }
        Arm::AlterFunction => {
            let parts: Vec<&str> = sql.split_whitespace().collect();
            function::alter_function(state, identity, database_id, &parts).await
        }
        Arm::ShowFunctions => function::show_functions(state, identity, database_id),
        Arm::AlterCollection(sub) => match sub {
            AlterCollectionArm::StateConstraint => {
                constraint::add_state_constraint(state, identity, database_id, sql).await
            }
            AlterCollectionArm::TransitionCheck => {
                constraint::add_transition_check(state, identity, database_id, sql).await
            }
            AlterCollectionArm::CheckConstraint => {
                constraint::add_check_constraint(state, identity, database_id, sql).await
            }
            AlterCollectionArm::SetPermissionTree => {
                permission_tree::set_permission_tree(state, identity, database_id, sql).await
            }
            AlterCollectionArm::DropPermissionTree => {
                permission_tree::drop_permission_tree(state, identity, database_id, sql).await
            }
            AlterCollectionArm::AddPeriodLock => {
                period_lock::add_period_lock(state, identity, database_id, sql).await
            }
            AlterCollectionArm::DropPeriodLock => {
                let parts: Vec<&str> = sql.split_whitespace().collect();
                period_lock::drop_period_lock(state, identity, database_id, &parts).await
            }
        },
        Arm::ShowConstraints => constraint::show_constraints(state, identity, database_id, sql),
        Arm::DropConstraint => {
            let parts: Vec<&str> = sql.split_whitespace().collect();
            constraint::drop_constraint(state, identity, database_id, &parts).await
        }
        Arm::CreateTypeguard => {
            typeguard::create_typeguard(state, identity, database_id, sql).await
        }
        Arm::AlterTypeguard => typeguard::alter_typeguard(state, identity, database_id, sql).await,
        Arm::DropTypeguard => typeguard::drop_typeguard(state, identity, database_id, sql).await,
        Arm::ValidateTypeguard => {
            typeguard::validate_typeguard(state, identity, database_id, sql).await
        }
        Arm::ShowTypeguard => typeguard::show_typeguard(state, identity, database_id, sql),
        Arm::ShowTypeguards => typeguard::show_typeguards(state, identity, database_id, sql),
    })
}

/// An `ALTER COLLECTION` form this family handles.
#[derive(Debug, PartialEq, Eq)]
enum AlterCollectionArm {
    /// `ADD CONSTRAINT <name> ON COLUMN <col> TRANSITIONS (...)`.
    StateConstraint,
    /// `ADD TRANSITION CHECK <name> (...)`.
    TransitionCheck,
    /// `ADD CONSTRAINT <name> CHECK (...)`.
    CheckConstraint,
    /// `SET PERMISSION_TREE = '...'`.
    SetPermissionTree,
    /// `DROP PERMISSION_TREE`.
    DropPermissionTree,
    /// `ADD PERIOD LOCK ON <col> REFERENCES ...`.
    AddPeriodLock,
    /// `DROP PERIOD LOCK`.
    DropPeriodLock,
}

/// Recognize an `ALTER COLLECTION <name> <clause>` form by the clause that
/// follows the name. A keyword inside the name, a literal, or a parenthesized
/// predicate never selects an arm.
fn alter_collection_arm(sql: &str) -> Option<AlterCollectionArm> {
    if !mentions(sql, "ALTER") {
        return None;
    }
    let tokens = RouteTokens::new(sql);
    if !tokens.leads_with(&["ALTER", "COLLECTION"]) {
        return None;
    }
    let clause = tokens.skip_name(2);
    if tokens.phrase_at(clause, &["ADD", "CONSTRAINT"]) {
        let after_constraint_name = tokens.skip_name(clause + 2);
        if tokens.has_word_from(after_constraint_name, "TRANSITIONS") {
            return Some(AlterCollectionArm::StateConstraint);
        }
        if tokens.has_word_from(after_constraint_name, "CHECK") {
            return Some(AlterCollectionArm::CheckConstraint);
        }
        return None;
    }
    [
        (
            &["ADD", "TRANSITION", "CHECK"][..],
            AlterCollectionArm::TransitionCheck,
        ),
        (
            &["SET", "PERMISSION_TREE"][..],
            AlterCollectionArm::SetPermissionTree,
        ),
        (
            &["DROP", "PERMISSION_TREE"][..],
            AlterCollectionArm::DropPermissionTree,
        ),
        (
            &["ADD", "PERIOD", "LOCK"][..],
            AlterCollectionArm::AddPeriodLock,
        ),
        (
            &["DROP", "PERIOD", "LOCK"][..],
            AlterCollectionArm::DropPeriodLock,
        ),
    ]
    .into_iter()
    .find(|(clause_words, _)| tokens.phrase_at(clause, clause_words))
    .map(|(_, arm)| arm)
}

/// Whether a `CREATE FUNCTION` declares `LANGUAGE WASM` in its header, before
/// its `AS` body.
fn is_wasm_function(sql: &str) -> bool {
    mentions(sql, "WASM") && RouteTokens::new(sql).has_phrase_before(&["LANGUAGE", "WASM"], "AS")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn each_alter_collection_clause_selects_its_arm() {
        let cases = [
            (
                "ALTER COLLECTION orders ADD CONSTRAINT flow ON COLUMN status \
                 TRANSITIONS ('a' -> 'b')",
                AlterCollectionArm::StateConstraint,
            ),
            (
                "ALTER COLLECTION orders ADD TRANSITION CHECK guard (NEW.n > OLD.n)",
                AlterCollectionArm::TransitionCheck,
            ),
            (
                "ALTER COLLECTION orders ADD CONSTRAINT positive CHECK (n > 0)",
                AlterCollectionArm::CheckConstraint,
            ),
            (
                "ALTER COLLECTION docs SET PERMISSION_TREE = '{}'",
                AlterCollectionArm::SetPermissionTree,
            ),
            (
                "ALTER COLLECTION docs DROP PERMISSION_TREE",
                AlterCollectionArm::DropPermissionTree,
            ),
            (
                "ALTER COLLECTION journal ADD PERIOD LOCK ON period REFERENCES periods(id)",
                AlterCollectionArm::AddPeriodLock,
            ),
            (
                "alter collection journal drop period lock",
                AlterCollectionArm::DropPeriodLock,
            ),
        ];
        for (sql, arm) in cases {
            assert_eq!(alter_collection_arm(sql), Some(arm), "{sql}");
        }
    }

    /// A keyword spelled as a collection name, a constraint name, or inside a
    /// literal selects nothing.
    #[test]
    fn a_keyword_in_a_name_or_literal_selects_no_arm() {
        // The constraint is named `transitions`: it is a CHECK constraint.
        assert_eq!(
            alter_collection_arm(
                "ALTER COLLECTION orders ADD CONSTRAINT transitions CHECK (n > 0)"
            ),
            Some(AlterCollectionArm::CheckConstraint)
        );
        // The collection is named `period`, the clause is a permission tree.
        assert_eq!(
            alter_collection_arm("ALTER COLLECTION \"drop period lock\" DROP PERMISSION_TREE"),
            Some(AlterCollectionArm::DropPermissionTree)
        );
        // The JSON literal names a period lock; the clause sets a tree.
        assert_eq!(
            alter_collection_arm(
                "ALTER COLLECTION docs SET PERMISSION_TREE = '{\"ADD PERIOD LOCK\": 1}'"
            ),
            Some(AlterCollectionArm::SetPermissionTree)
        );
        // `ADD COLUMN transitions` is no clause of this family.
        assert_eq!(
            alter_collection_arm("ALTER COLLECTION orders ADD COLUMN transitions TEXT"),
            None
        );
    }

    #[test]
    fn wasm_is_recognized_in_the_header_only() {
        assert!(is_wasm_function(
            "CREATE FUNCTION f(x INT) RETURNS INT LANGUAGE WASM AS 'AGFzbQ=='"
        ));
        assert!(!is_wasm_function(
            "CREATE FUNCTION f(x INT) RETURNS TEXT AS 'LANGUAGE WASM'"
        ));
    }
}
