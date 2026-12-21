use super::*;

fn stored(conditions_json: &str) -> StoredScopeGrant {
    StoredScopeGrant {
        scope_name: "pro:all".into(),
        grantee_type: "user".into(),
        grantee_id: "u1".into(),
        granted_by: "admin".into(),
        granted_at: 1_000,
        expires_at: 0,
        grace_period_secs: 0,
        on_expire_action: String::new(),
        conditions_json: conditions_json.into(),
    }
}

/// The catalog record is what survives a restart and what travels
/// through raft, so conditions have to make the round trip unchanged.
#[test]
fn conditions_round_trip_through_the_catalog_record() {
    let conditions = vec![
        GrantCondition::Temporal {
            start_hour: 9,
            end_hour: 17,
            days: vec![1, 2, 3, 4, 5],
        },
        GrantCondition::RequireIp {
            allowed_cidrs: vec!["10.0.0.0/8".into()],
        },
    ];
    let grant = ScopeGrant {
        scope_name: "pro:all".into(),
        grantee_type: "user".into(),
        grantee_id: "u1".into(),
        granted_by: "admin".into(),
        granted_at: 1_000,
        expires_at: 0,
        grace_period_secs: 0,
        on_expire_action: String::new(),
        conditions: conditions.clone(),
    };

    let restored = ScopeGrant::from_stored(&grant.to_stored().expect("serialize")).expect("decode");

    assert_eq!(restored.conditions, conditions);
}

#[test]
fn an_unconditional_grant_stores_no_condition_payload() {
    let grant = ScopeGrant::from_stored(&stored("")).expect("decode");
    assert!(grant.conditions.is_empty());
    assert!(
        grant
            .to_stored()
            .expect("serialize")
            .conditions_json
            .is_empty()
    );
}

/// Fail closed on an unreadable restriction: a condition payload naming
/// something this build does not understand must not decode into an
/// unconditional grant. `ScopeGrantStore::open` drops such a grant.
#[test]
fn undecodable_conditions_are_rejected_rather_than_ignored() {
    assert!(ScopeGrant::from_stored(&stored("[{\"RequireTelepathy\":{}}]")).is_err());
    assert!(ScopeGrant::from_stored(&stored("not json at all")).is_err());
}
