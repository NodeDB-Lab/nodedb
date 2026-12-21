use crate::control::security::redaction::{
    RedactionMode, RedactionPolicy, RedactionRule, RedactionStore,
};
use crate::event::field_diff::DiffOp;

use super::*;

fn store_with(collection: &str, role: &str, field: &str, mode: RedactionMode) -> RedactionStore {
    let store = RedactionStore::new();
    store.create_policy(RedactionPolicy {
        name: format!("{collection}_{role}_{field}"),
        tenant_id: 1,
        collection: collection.into(),
        display_collection: collection.into(),
        for_role: role.into(),
        rules: vec![RedactionRule {
            field: field.into(),
            mode,
        }],
    });
    store
}

fn masked(collection: &str, role: &str, field: &str) -> RedactionStore {
    store_with(collection, role, field, RedactionMode::Mask("***".into()))
}

fn scope(role: &str) -> CdcSubscriberScope {
    CdcSubscriberScope::new(TenantId::new(1), vec![role.to_string()])
}

fn event(
    collection: &str,
    op: &str,
    new_value: Option<serde_json::Value>,
    old_value: Option<serde_json::Value>,
) -> Arc<CdcEvent> {
    Arc::new(CdcEvent {
        sequence: 1,
        partition: 0,
        collection: collection.into(),
        op: op.into(),
        row_id: "row-1".into(),
        event_time: 0,
        lsn: 10,
        index: 10,
        epoch: 0,
        database_id: DatabaseId::DEFAULT,
        tenant_id: 1,
        new_value,
        old_value,
        new_value_mp: Default::default(),
        old_value_mp: Default::default(),
        schema_version: 0,
        field_diffs: None,
        system_time_ms: None,
        valid_time_ms: None,
        source: crate::event::EventSource::User,
    })
}

fn row(email: &str) -> serde_json::Value {
    serde_json::json!({"email": email, "name": "Alice"})
}

/// The leak this closes: a CDC subscriber read every stored column of the
/// written row, whatever the SELECT path would have masked.
#[test]
fn delivered_new_value_carries_the_mask_for_a_ruled_role() {
    let store = masked("users", "support", "email");
    let mut scope = scope("support");
    let event = event("users", "INSERT", Some(row("a@b.c")), None);

    let delivered = scope.apply(&store, &event).expect("event is deliverable");

    let new_value = delivered.new_value.as_ref().expect("new value");
    assert_eq!(new_value["email"], "***");
    assert_eq!(new_value["name"], "Alice");
}

/// A CDC event names its collection bare, and a policy created in a
/// non-default database is stored under the qualified name. The lookup
/// qualifies by the event's database, so the mask applies there too.
#[test]
fn mask_applies_in_a_non_default_database() {
    let store = masked("7/users", "support", "email");
    let mut scope = scope("support");
    let mut raw = CdcEvent::clone(&event("users", "INSERT", Some(row("a@b.c")), None));
    raw.database_id = DatabaseId::new(7);
    let delivered = scope
        .apply(&store, &Arc::new(raw))
        .expect("event is deliverable");
    assert_eq!(delivered.new_value.as_ref().expect("new")["email"], "***");

    // The same bare name in the default database is another collection.
    let clear = scope
        .apply(&store, &event("users", "INSERT", Some(row("a@b.c")), None))
        .expect("event is deliverable");
    assert_eq!(clear.new_value.as_ref().expect("new")["email"], "a@b.c");
}

/// An UPDATE pre-image is the same row one version back — masking only the
/// post-image would hand the subscriber the cleartext it just removed.
#[test]
fn update_old_value_is_redacted_like_the_new_value() {
    let store = masked("users", "support", "email");
    let mut scope = scope("support");
    let event = event(
        "users",
        "UPDATE",
        Some(row("new@b.c")),
        Some(row("old@b.c")),
    );

    let delivered = scope.apply(&store, &event).expect("event is deliverable");

    assert_eq!(delivered.new_value.as_ref().expect("new")["email"], "***");
    assert_eq!(delivered.old_value.as_ref().expect("old")["email"], "***");
}

/// A diff restates the changed column's values beside its path, so it
/// leaks exactly what the rule removed from the two payloads.
#[test]
fn field_diffs_of_a_ruled_column_are_redacted_on_both_sides() {
    let store = masked("users", "support", "email");
    let mut scope = scope("support");
    let mut raw = CdcEvent::clone(&event(
        "users",
        "UPDATE",
        Some(row("new@b.c")),
        Some(row("old@b.c")),
    ));
    raw.field_diffs = Some(vec![
        FieldDiff {
            field: "email".into(),
            op: DiffOp::Modified,
            old_value: Some(serde_json::json!("old@b.c")),
            new_value: Some(serde_json::json!("new@b.c")),
        },
        FieldDiff {
            field: "name".into(),
            op: DiffOp::Modified,
            old_value: Some(serde_json::json!("Alice")),
            new_value: Some(serde_json::json!("Alicia")),
        },
    ]);

    let delivered = scope
        .apply(&store, &Arc::new(raw))
        .expect("event is deliverable");

    let diffs = delivered.field_diffs.as_ref().expect("diffs");
    assert_eq!(diffs.len(), 2, "the diff list shape must not change");
    assert_eq!(diffs[0].old_value, Some(serde_json::json!("***")));
    assert_eq!(diffs[0].new_value, Some(serde_json::json!("***")));
    assert_eq!(diffs[1].old_value, Some(serde_json::json!("Alice")));
    assert_eq!(diffs[1].new_value, Some(serde_json::json!("Alicia")));
}

/// A nested path is rooted at the column a rule can name, so a rule on the
/// container also covers the diffs reaching inside it.
#[test]
fn nested_diff_path_is_matched_by_its_root_column() {
    let store = masked("docs", "support", "blocks");
    let mut scope = scope("support");
    let mut raw = CdcEvent::clone(&event("docs", "UPDATE", None, None));
    raw.field_diffs = Some(vec![FieldDiff {
        field: "blocks[3].content".into(),
        op: DiffOp::Modified,
        old_value: Some(serde_json::json!("secret")),
        new_value: Some(serde_json::json!("also secret")),
    }]);

    let delivered = scope
        .apply(&store, &Arc::new(raw))
        .expect("event is deliverable");

    // The path is preserved so the subscriber still sees WHICH field
    // changed, but both sides of the value are masked — a diff restates
    // the column's before and after, so leaving either in the clear would
    // hand back exactly what the rule removes.
    let diffs = delivered.field_diffs.as_ref().expect("diffs");
    assert_eq!(diffs[0].field, "blocks[3].content");
    assert_eq!(diffs[0].old_value, Some(serde_json::json!("***")));
    assert_eq!(diffs[0].new_value, Some(serde_json::json!("***")));
}

/// A subscriber whose roles no policy names reads the stored values, and
/// reads the very same buffered event rather than a rewritten copy.
#[test]
fn unruled_role_receives_the_stored_values_unchanged() {
    let store = masked("users", "support", "email");
    let mut scope = scope("analyst");
    let event = event("users", "INSERT", Some(row("a@b.c")), None);

    let delivered = scope.apply(&store, &event).expect("event is deliverable");

    assert_eq!(delivered.new_value.as_ref().expect("new")["email"], "a@b.c");
    assert!(Arc::ptr_eq(&event, &delivered));
}

/// No policy at all must leave the frame exactly as buffered — the shared
/// event is handed on without a decode or re-encode.
#[test]
fn no_policy_delivers_the_identical_event() {
    let store = RedactionStore::new();
    let mut scope = scope("support");
    let event = event("users", "INSERT", Some(row("a@b.c")), None);

    let delivered = scope.apply(&store, &event).expect("event is deliverable");

    assert!(Arc::ptr_eq(&event, &delivered));
    assert_eq!(delivered.to_json_bytes(), event.to_json_bytes());
}

/// A rule on another collection must not reach this event, and the cached
/// inputs must be rebuilt when a wildcard stream crosses collections.
#[test]
fn cached_inputs_are_rebuilt_when_the_collection_changes() {
    let store = masked("users", "support", "email");
    let mut scope = scope("support");

    let ruled = scope
        .apply(&store, &event("users", "INSERT", Some(row("a@b.c")), None))
        .expect("deliverable");
    assert_eq!(ruled.new_value.as_ref().expect("new")["email"], "***");

    let unruled = scope
        .apply(&store, &event("audit", "INSERT", Some(row("d@e.f")), None))
        .expect("deliverable");
    assert_eq!(unruled.new_value.as_ref().expect("new")["email"], "d@e.f");

    let ruled_again = scope
        .apply(&store, &event("users", "INSERT", Some(row("g@h.i")), None))
        .expect("deliverable");
    assert_eq!(ruled_again.new_value.as_ref().expect("new")["email"], "***");
}

/// A payload a rule covers but that is not a stored row map cannot be
/// redacted, so the event is refused rather than delivered in the clear.
#[test]
fn unreadable_payload_under_an_applicable_rule_is_dropped() {
    let store = masked("users", "support", "email");
    let mut scope = scope("support");

    assert!(
        scope
            .apply(
                &store,
                &event("users", "INSERT", Some(serde_json::json!("opaque")), None)
            )
            .is_none()
    );
    assert!(
        scope
            .apply(
                &store,
                &event("users", "DELETE", None, Some(serde_json::json!(7)))
            )
            .is_none(),
        "an unreadable pre-image is refused exactly like a post-image"
    );
}

/// The same payload under no applicable rule is delivered untouched — the
/// refusal is scoped to what a policy actually covers.
#[test]
fn unreadable_payload_without_an_applicable_rule_is_delivered() {
    let store = masked("users", "support", "email");
    let mut scope = scope("analyst");

    assert!(
        scope
            .apply(
                &store,
                &event("users", "INSERT", Some(serde_json::json!("opaque")), None)
            )
            .is_some()
    );
}

/// A `Null` rule keeps the column present and valued null, so the frame a
/// subscriber parses keeps its shape.
#[test]
fn null_rule_keeps_the_column_present() {
    let store = store_with("users", "support", "email", RedactionMode::Null);
    let mut scope = scope("support");

    let delivered = scope
        .apply(&store, &event("users", "INSERT", Some(row("a@b.c")), None))
        .expect("deliverable");

    let new_value = delivered.new_value.as_ref().expect("new value");
    assert_eq!(new_value["email"], serde_json::Value::Null);
    assert_eq!(new_value["name"], "Alice");
}

/// A batch keeps its deliverable events in order and loses only the ones
/// that could not be redacted.
#[test]
fn retain_deliverable_keeps_order_and_drops_only_the_refused() {
    let store = masked("users", "support", "email");
    let mut scope = scope("support");
    let mut events = vec![
        event("users", "INSERT", Some(row("a@b.c")), None),
        event("users", "INSERT", Some(serde_json::json!("opaque")), None),
        event("audit", "INSERT", Some(row("d@e.f")), None),
    ];

    scope.retain_deliverable(&store, &mut events);

    assert_eq!(events.len(), 2);
    assert_eq!(events[0].new_value.as_ref().expect("new")["email"], "***");
    assert_eq!(events[1].collection, "audit");
}

/// An authenticated caller holding no roles matches no policy keyed on one,
/// exactly as on the SELECT path, so the batch is delivered as buffered.
#[test]
fn subscriber_without_roles_delivers_every_event_untouched() {
    let store = masked("users", "support", "email");
    let mut scope = CdcSubscriberScope::new(TenantId::new(1), Vec::new());
    let original = event("users", "INSERT", Some(row("a@b.c")), None);
    let mut events = vec![Arc::clone(&original)];

    scope.retain_deliverable(&store, &mut events);

    assert_eq!(events.len(), 1);
    assert!(Arc::ptr_eq(&original, &events[0]));
}

fn roleless_subscription() -> CdcSubscriberScope {
    CdcSubscriberScope::with_origin(
        TenantId::new(1),
        Vec::new(),
        ScopeOrigin::CapturedSubscription,
    )
}

/// A subscription whose creator held no roles matches no rule on the
/// collection. Nothing can prove the webhook or Kafka destination entitled,
/// so the events are withheld for any role's policy.
#[test]
fn roleless_subscription_drops_events_of_a_protected_collection() {
    let store = masked("users", "support", "email");
    let mut scope = roleless_subscription();

    assert!(
        scope
            .apply(&store, &event("users", "INSERT", Some(row("a@b.c")), None))
            .is_none()
    );
}

/// The refusal is per collection. A stream over a collection no policy
/// covers keeps delivering.
#[test]
fn roleless_subscription_still_delivers_an_unprotected_collection() {
    let store = masked("users", "support", "email");
    let mut scope = roleless_subscription();
    let original = event("audit", "INSERT", Some(row("d@e.f")), None);

    let delivered = scope
        .apply(&store, &original)
        .expect("an unprotected collection has no entitlement to prove");

    assert!(Arc::ptr_eq(&original, &delivered));
    assert_eq!(delivered.new_value.as_ref().expect("new")["email"], "d@e.f");
}

/// A wildcard subscription mixes both, and each event is decided on its own
/// collection.
#[test]
fn roleless_wildcard_subscription_withholds_only_the_protected_collection() {
    let store = masked("users", "support", "email");
    let mut scope = roleless_subscription();
    let mut events = vec![
        event("users", "INSERT", Some(row("a@b.c")), None),
        event("audit", "INSERT", Some(row("d@e.f")), None),
    ];

    scope.retain_deliverable(&store, &mut events);

    assert_eq!(events.len(), 1);
    assert_eq!(events[0].collection, "audit");
}

/// A subscription that DID capture roles is evaluated normally — the
/// refusal keys on the empty list, never on the delivery surface.
#[test]
fn subscription_with_captured_roles_is_redacted_not_dropped() {
    let store = masked("users", "support", "email");
    let mut scope = CdcSubscriberScope::with_origin(
        TenantId::new(1),
        vec!["support".to_string()],
        ScopeOrigin::CapturedSubscription,
    );

    let delivered = scope
        .apply(&store, &event("users", "INSERT", Some(row("a@b.c")), None))
        .expect("a captured role resolves a policy, so the event is redacted");

    assert_eq!(delivered.new_value.as_ref().expect("new")["email"], "***");
}

/// The Event-Plane delivery tasks resolve their scope from the roles the
/// Control Plane captured onto the subscription when it was created —
/// never from a live identity, which does not exist on that plane.
#[test]
fn event_plane_scope_comes_from_the_captured_subscription_roles() {
    use crate::event::cdc::stream_def::{
        ChangeStreamDef, CompactionConfig, LateDataPolicy, OpFilter, RetentionConfig, StreamFormat,
    };

    let dir = tempfile::tempdir().expect("tempdir");
    let (_, _, state, _, _) = crate::event::test_utils::event_test_deps(&dir);
    let database_id = DatabaseId::new(7);
    state.redaction.create_policy(RedactionPolicy {
        name: "users_support_email".into(),
        tenant_id: 1,
        collection: "users".into(),
        display_collection: "users".into(),
        for_role: "support".into(),
        rules: vec![RedactionRule {
            field: "email".into(),
            mode: RedactionMode::Mask("***".into()),
        }],
    });
    state.stream_registry.register(ChangeStreamDef {
        database_id,
        tenant_id: 1,
        name: "orders_stream".into(),
        collection: "*".into(),
        op_filter: OpFilter::all(),
        format: StreamFormat::Json,
        retention: RetentionConfig::default(),
        compaction: CompactionConfig::default(),
        webhook: crate::event::webhook::WebhookConfig::default(),
        late_data: LateDataPolicy::default(),
        kafka: crate::event::kafka::KafkaDeliveryConfig::default(),
        owner: "admin".into(),
        created_at: 0,
        subscriber_roles: vec!["support".into()],
        modification_hlc: nodedb_types::Hlc::ZERO,
    });

    let mut subscriber = CdcSubscriberScope::for_stream(&state, database_id, 1, "orders_stream")
        .expect("a registered stream carries a subscriber scope");
    let delivered = subscriber
        .apply(
            &state.redaction,
            &event("users", "INSERT", Some(row("a@b.c")), None),
        )
        .expect("deliverable");
    assert_eq!(delivered.new_value.as_ref().expect("new")["email"], "***");

    assert!(
        CdcSubscriberScope::for_stream(&state, database_id, 1, "no_such_stream").is_none(),
        "a stream with no subscription record has no scope, so nothing may be delivered"
    );
}

#[test]
fn diff_root_field_reports_the_column_a_rule_can_name() {
    assert_eq!(diff_root_field("email"), "email");
    assert_eq!(diff_root_field("metadata.tags"), "metadata");
    assert_eq!(diff_root_field("blocks[3].content"), "blocks");
}
