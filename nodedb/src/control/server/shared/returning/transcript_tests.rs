use super::*;

struct Access(Cell<i64>);
impl SequenceAccess for Access {
    fn nextval(&self, _: &str) -> crate::Result<i64> {
        self.0.set(self.0.get() + 1);
        Ok(self.0.get())
    }
    fn currval(&self, _: &str) -> crate::Result<i64> {
        Ok(self.0.get())
    }
    fn setval(&self, _: &str, value: i64) -> crate::Result<i64> {
        self.0.set(value);
        Ok(value)
    }
}

#[test]
fn identical_replay_reuses_results_without_setval_or_nextval() {
    let access = Access(Cell::new(0));
    let transcript = AccessorTranscript::default();
    let first = transcript.begin(&access);
    assert_eq!(first.nextval("s").expect("nextval"), 1);
    assert_eq!(first.setval("s", 40).expect("setval"), 40);
    first.finish().expect("finish");
    access.0.set(100);
    let replay = transcript.begin(&access);
    assert_eq!(replay.nextval("s").expect("replay nextval"), 1);
    assert_eq!(replay.setval("s", 40).expect("replay setval"), 40);
    replay.finish().expect("finish replay");
    assert_eq!(access.0.get(), 100);
    assert_eq!(transcript.entries().len(), 2);
    assert_eq!(
        transcript.sequence_effects(),
        vec![
            (AccessorInvocation::Nextval("s".into()), 1),
            (AccessorInvocation::Setval("s".into(), 40), 40),
        ]
    );
}

struct Fresh;
impl SequenceAccess for Fresh {
    fn nextval(&self, name: &str) -> crate::Result<i64> {
        Err(crate::Error::UndefinedObject {
            kind: "sequence",
            name: name.into(),
        })
    }
    fn currval(&self, name: &str) -> crate::Result<i64> {
        Err(crate::Error::ObjectNotInPrerequisiteState {
            object: name.into(),
            detail: format!("currval of sequence \"{name}\" is not yet defined in this session"),
        })
    }
    fn setval(&self, _: &str, value: i64) -> crate::Result<i64> {
        Ok(value)
    }
}

/// An accessor error keeps its type, on the first call and on a
/// replay, so a refusal keeps SQLSTATE 55000 or 42704.
#[test]
fn accessor_errors_keep_their_type_on_replay() {
    let transcript = AccessorTranscript::default();
    for _ in 0..2 {
        let access = transcript.begin(&Fresh);
        assert!(matches!(
            access.currval("s"),
            Err(crate::Error::ObjectNotInPrerequisiteState { .. })
        ));
        assert!(matches!(
            access.nextval("gone"),
            Err(crate::Error::UndefinedObject {
                kind: "sequence",
                ..
            })
        ));
    }
}

#[test]
fn a_currval_is_no_sequence_effect() {
    let access = Access(Cell::new(3));
    let transcript = AccessorTranscript::default();
    let first = transcript.begin(&access);
    assert_eq!(first.currval("s").expect("currval"), 3);
    first.finish().expect("finish");
    assert!(transcript.sequence_effects().is_empty());
}

#[test]
fn changed_kind_arguments_or_length_conflict_without_new_calls() {
    let access = Access(Cell::new(0));
    let transcript = AccessorTranscript::default();
    transcript.begin(&access).setval("s", 5).expect("setval");
    assert!(matches!(
        transcript.begin(&access).setval("s", 6),
        Err(crate::Error::CalvinSerializationConflict)
    ));
    assert!(matches!(
        transcript.begin(&access).setval("other", 5),
        Err(crate::Error::CalvinSerializationConflict)
    ));
    assert!(matches!(
        transcript.begin(&access).currval("s"),
        Err(crate::Error::CalvinSerializationConflict)
    ));
    assert!(matches!(
        transcript.begin(&access).finish(),
        Err(crate::Error::CalvinSerializationConflict)
    ));
    let replay = transcript.begin(&access);
    replay.setval("s", 5).expect("replay");
    assert!(matches!(
        replay.nextval("s"),
        Err(crate::Error::CalvinSerializationConflict)
    ));
    assert_eq!(access.0.get(), 5);
}
#[test]
fn identical_arguments_at_another_expression_occurrence_conflict_without_calls() {
    let access = Access(Cell::new(0));
    let transcript = AccessorTranscript::default();
    let first = transcript.begin(&access);
    first.set_occurrence(0, 1);
    first.nextval("s").expect("first occurrence");
    for (row, expression) in [(0, 0), (1, 1)] {
        let replay = transcript.begin(&access);
        replay.set_occurrence(row, expression);
        assert!(matches!(
            replay.nextval("s"),
            Err(crate::Error::CalvinSerializationConflict)
        ));
    }
    assert_eq!(access.0.get(), 1);
}
