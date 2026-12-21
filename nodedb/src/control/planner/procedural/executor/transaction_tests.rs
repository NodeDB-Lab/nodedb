use super::*;

fn remote(sql: &str) -> RemoteWrite {
    RemoteWrite {
        target_vshard: 7,
        sql: sql.into(),
    }
}

fn publish(payload: &str) -> PreparedPublish {
    PreparedPublish {
        database_id: 1,
        tenant_id: 1,
        topic: "events".into(),
        payload: payload.into(),
        metadata_floor: 0,
    }
}

#[test]
fn rollback_drops_every_effect() {
    let mut ctx = ProcedureTransactionCtx::new();
    ctx.buffer_remote(remote("a")).unwrap();
    ctx.buffer_publish(publish("p")).unwrap();
    ctx.rollback();
    assert!(ctx.take_effects().is_empty());
}

#[test]
fn rollback_to_savepoint_truncates_effects() {
    let mut ctx = ProcedureTransactionCtx::new();
    ctx.buffer_remote(remote("a")).unwrap();
    ctx.buffer_publish(publish("kept")).unwrap();
    ctx.savepoint("sp1");
    ctx.buffer_remote(remote("b")).unwrap();
    ctx.buffer_publish(publish("dropped")).unwrap();

    ctx.rollback_to("sp1").unwrap();
    let effects = ctx.take_effects();
    assert_eq!(effects.remote, vec![remote("a")]);
    assert_eq!(effects.publishes, vec![publish("kept")]);
}

#[test]
fn nested_savepoints_rewind_in_order() {
    let mut ctx = ProcedureTransactionCtx::new();
    ctx.buffer_remote(remote("a")).unwrap();
    ctx.savepoint("sp1");
    ctx.buffer_remote(remote("b")).unwrap();
    ctx.savepoint("sp2");
    ctx.buffer_remote(remote("c")).unwrap();

    ctx.rollback_to("sp2").unwrap();
    ctx.rollback_to("sp1").unwrap();
    assert_eq!(ctx.take_effects().remote, vec![remote("a")]);
}

#[test]
fn released_savepoint_keeps_effects() {
    let mut ctx = ProcedureTransactionCtx::new();
    ctx.savepoint("sp1");
    ctx.buffer_remote(remote("a")).unwrap();
    ctx.release_savepoint("sp1").unwrap();
    assert!(ctx.rollback_to("sp1").is_err());
    assert_eq!(ctx.take_effects().remote.len(), 1);
}

#[test]
fn unknown_savepoint_is_refused() {
    let mut ctx = ProcedureTransactionCtx::new();
    for error in [
        ctx.rollback_to("nope").expect_err("unknown savepoint"),
        ctx.release_savepoint("nope")
            .expect_err("unknown savepoint"),
    ] {
        assert_eq!(
            crate::error_classify::classify(&error).code(),
            nodedb_types::error::ErrorCode::INVALID_SAVEPOINT_SPECIFICATION
        );
    }
}

#[test]
fn effects_are_bounded() {
    let mut ctx = ProcedureTransactionCtx::new();
    for _ in 0..MAX_POST_COMMIT_EFFECTS {
        ctx.buffer_remote(remote("w")).unwrap();
    }
    assert!(ctx.buffer_remote(remote("over")).is_err());
    assert!(ctx.buffer_publish(publish("over")).is_err());
    assert_eq!(ctx.take_effects().remote.len(), MAX_POST_COMMIT_EFFECTS);
}
