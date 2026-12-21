use nodedb_crdt::CompensationHint;

use super::*;

fn violation_with(hint: CompensationHint) -> Violation {
    Violation {
        constraint_name: "c".into(),
        reason: "boom".into(),
        hint,
    }
}

#[test]
fn translator_maps_each_hint() {
    assert_eq!(
        violation_to_type(&violation_with(CompensationHint::RetryWithDifferentValue {
            field: "email".into(),
            conflicting_value: "x".into(),
            suggestion: "x2".into(),
        })),
        ViolationType::UniqueViolation {
            field: "email".into(),
            value: "x".into(),
        }
    );
    assert_eq!(
        violation_to_type(&violation_with(CompensationHint::CreateReferencedRow {
            ref_collection: "orgs".into(),
            ref_key: "id".into(),
            missing_value: "org-7".into(),
        })),
        ViolationType::ForeignKeyMissing {
            referenced_id: "org-7".into(),
        }
    );
    assert_eq!(
        violation_to_type(&violation_with(CompensationHint::ProvideRequiredField {
            field: "name".into(),
        })),
        ViolationType::NotNullViolation {
            field: "name".into(),
        }
    );
    assert_eq!(
        violation_to_type(&violation_with(CompensationHint::ManualIntervention {
            reason: "nope".into(),
        })),
        ViolationType::ConstraintViolation {
            detail: "boom".into(),
        }
    );
    assert_eq!(
        violation_to_type(&violation_with(CompensationHint::DeleteThenRetry {
            collection: "users".into(),
            conflicting_key: "a".into(),
        })),
        ViolationType::ConstraintViolation {
            detail: "boom".into(),
        }
    );
}
