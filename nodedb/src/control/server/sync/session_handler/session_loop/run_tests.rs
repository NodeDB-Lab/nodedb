use super::*;

#[tokio::test]
async fn a_refresh_scope_change_resets_the_bindings() {
    let mut session = SyncSession::new("scope-change".into());
    session.tenant_id = Some(crate::types::TenantId::new(1));
    let mut channels = SessionChannels {
        crdt_registered: true,
        presence_registered: true,
        ..Default::default()
    };
    session.presence_shapes.insert("orders".into());
    let before = push_scope(&session);

    assert!(!reset_on_scope_change(before, &mut session, &mut channels, &None).await);
    assert!(
        channels.crdt_registered,
        "an unchanged scope keeps the bindings"
    );

    session.tenant_id = Some(crate::types::TenantId::new(2));
    assert!(reset_on_scope_change(before, &mut session, &mut channels, &None).await);
    assert!(!channels.crdt_registered);
    assert!(!channels.presence_registered);
    assert!(session.presence_shapes.is_empty());
}
