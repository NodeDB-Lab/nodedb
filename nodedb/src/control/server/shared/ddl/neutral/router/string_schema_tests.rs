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
        alter_collection_arm("ALTER COLLECTION orders ADD CONSTRAINT transitions CHECK (n > 0)"),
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
