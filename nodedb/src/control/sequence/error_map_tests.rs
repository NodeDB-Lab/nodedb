use super::*;

#[test]
fn not_found_is_undefined_object_on_both_surfaces() {
    let sql = map_sequence_error("s", SequenceError::NotFound { name: "s".into() });
    assert!(matches!(
        sql,
        SqlError::UndefinedObject {
            kind: "sequence",
            ..
        }
    ));
    let err = sequence_error_to_error("s", SequenceError::NotFound { name: "s".into() });
    assert!(
        matches!(err, crate::Error::UndefinedObject { kind: "sequence", ref name } if name == "s")
    );
}

#[test]
fn exhausted_is_prerequisite_state_on_both_surfaces() {
    let sql = map_sequence_error("s", SequenceError::Exhausted { name: "s".into() });
    assert!(matches!(sql, SqlError::ObjectNotInPrerequisiteState { .. }));
    let err = sequence_error_to_error("s", SequenceError::Exhausted { name: "s".into() });
    assert!(matches!(
        err,
        crate::Error::ObjectNotInPrerequisiteState { ref object, .. } if object == "s"
    ));
}
