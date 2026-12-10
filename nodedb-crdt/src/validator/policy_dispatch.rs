// SPDX-License-Identifier: Apache-2.0

//! Policy resolution dispatch for validation violations.

use crate::constraint::{Constraint, ConstraintKind};
use crate::dead_letter::CompensationHint;
use crate::error::Result;
use crate::policy::{ConflictPolicy, PolicyResolution, ResolvedAction};
use crate::row_lookup::RowLookup;

use super::core::Validator;
use super::incoming::IncomingDelta;
use super::types::{ProposedChange, ValidationOutcome, Violation};

impl Validator {
    fn resolve_constraint(&self, collection: &str, constraint_name: &str) -> Constraint {
        self.constraints
            .all()
            .iter()
            .find(|c| c.collection == collection && c.name == constraint_name)
            .or_else(|| {
                self.constraints
                    .all()
                    .iter()
                    .find(|c| c.name == constraint_name)
            })
            .cloned()
            .unwrap_or_else(|| Constraint {
                name: constraint_name.to_string(),
                collection: collection.to_string(),
                field: String::new(),
                kind: ConstraintKind::NotNull,
            })
    }

    fn resolve_rejected_violations(
        &mut self,
        change: &ProposedChange,
        incoming: IncomingDelta,
        violations: Vec<Violation>,
    ) -> Result<PolicyResolution> {
        let IncomingDelta {
            peer_id,
            auth,
            delta_bytes,
            hlc_timestamp,
        } = incoming;
        let policy = self.policies.get_owned(&change.collection);
        let classified: Vec<(Violation, Constraint, ConflictPolicy)> = violations
            .into_iter()
            .map(|v| {
                let constraint = self.resolve_constraint(&change.collection, &v.constraint_name);
                let kind_policy = policy.for_kind(&constraint.kind).clone();
                (v, constraint, kind_policy)
            })
            .collect();

        // Fail-closed precedence before mutating suffix_counter or queues:
        // EscalateToDlq > Custom (webhook) > CascadeDefer > AutoResolved.
        if let Some((first_esc_v, first_esc_constraint, _)) = classified
            .iter()
            .find(|(_, _, p)| matches!(p, ConflictPolicy::EscalateToDlq))
        {
            self.dlq
                .enqueue(crate::dead_letter::EnqueueDeadLetterArgs {
                    peer_id,
                    user_id: auth.user_id,
                    tenant_id: auth.tenant_id,
                    delta: delta_bytes,
                    constraint: first_esc_constraint,
                    reason: first_esc_v.reason.clone(),
                    hint: first_esc_v.hint.clone(),
                })?;

            tracing::info!(
                constraint = %first_esc_v.constraint_name,
                collection = %change.collection,
                "escalated to DLQ"
            );

            let ordered =
                order_violations(classified, |p| matches!(p, ConflictPolicy::EscalateToDlq));
            return Ok(PolicyResolution::Escalate {
                violations: ordered,
            });
        }

        let webhook_timeout = classified
            .iter()
            .filter_map(|(v, _, p)| match p {
                ConflictPolicy::Custom {
                    webhook_url,
                    timeout_secs,
                } => Some((
                    v.constraint_name.as_str(),
                    webhook_url.as_str(),
                    *timeout_secs,
                )),
                _ => None,
            })
            .fold(
                None::<(String, String, u64)>,
                |acc, (name, url, timeout)| match acc {
                    None => Some((name.to_string(), url.to_string(), timeout)),
                    Some((first_name, first_url, min_t)) => {
                        Some((first_name, first_url, min_t.min(timeout)))
                    }
                },
            );
        if let Some((first_name, webhook_url, timeout_secs)) = webhook_timeout {
            tracing::info!(
                constraint = %first_name,
                webhook_url = %webhook_url,
                "escalated to webhook"
            );
            let ordered =
                order_violations(classified, |p| matches!(p, ConflictPolicy::Custom { .. }));
            return Ok(PolicyResolution::WebhookRequired {
                webhook_url,
                timeout_secs,
                violations: ordered,
            });
        }

        let defer_cfg = classified
            .iter()
            .filter_map(|(v, c, p)| match p {
                ConflictPolicy::CascadeDefer {
                    max_retries,
                    ttl_secs,
                } => Some((v, c, *max_retries, *ttl_secs)),
                _ => None,
            })
            .fold(
                None::<(&Violation, &Constraint, u32, u64)>,
                |acc, cur| match acc {
                    None => Some(cur),
                    Some((v0, c0, mr0, ttl0)) => Some((v0, c0, mr0.min(cur.2), ttl0.min(cur.3))),
                },
            );
        if let Some((first_v, first_c, max_retries, ttl_secs)) = defer_cfg {
            let now_ms = nodedb_types::wall_now_ns() / nodedb_types::NANOS_PER_MS as u64;
            let first_retry_after_ms = 500u64;
            let id = self
                .deferred
                .enqueue(crate::deferred::EnqueueDeferredArgs {
                    peer_id,
                    user_id: auth.user_id,
                    tenant_id: auth.tenant_id,
                    delta: delta_bytes,
                    collection: change.collection.clone(),
                    constraint_name: first_c.name.clone(),
                    attempt: 0,
                    max_retries,
                    now_ms,
                    first_retry_after_ms,
                    ttl_secs,
                })?;
            tracing::info!(
                constraint = %first_v.constraint_name,
                deferred_id = id,
                reason = %first_v.reason,
                "resolved via CASCADE_DEFER (queued for retry)"
            );
            let ordered = order_violations(classified, |p| {
                matches!(p, ConflictPolicy::CascadeDefer { .. })
            });
            return Ok(PolicyResolution::Deferred {
                retry_after_ms: first_retry_after_ms,
                attempt: 0,
                violations: ordered,
            });
        }

        let mut renames = Vec::new();
        for (v, constraint, kind_policy) in classified {
            match kind_policy {
                ConflictPolicy::LastWriterWins => {
                    tracing::info!(
                        constraint = %v.constraint_name,
                        collection = %change.collection,
                        timestamp = hlc_timestamp,
                        reason = %v.reason,
                        "resolved via LAST_WRITER_WINS"
                    );
                }
                ConflictPolicy::RenameSuffix => {
                    let counter_key = (change.collection.clone(), constraint.field.clone());
                    let suffix = self.suffix_counter.entry(counter_key).or_insert(0);
                    *suffix += 1;
                    let base = change
                        .fields
                        .iter()
                        .find(|(f, _)| f == &constraint.field)
                        .map_or_else(|| "unknown".to_string(), |(_, val)| format_rename_base(val));
                    let new_value = format!("{base}_{suffix}");

                    tracing::info!(
                        constraint = %v.constraint_name,
                        field = %constraint.field,
                        new_value = %new_value,
                        "resolved via RENAME_APPEND_SUFFIX"
                    );

                    renames.push(ResolvedAction::RenamedField {
                        field: constraint.field,
                        new_value,
                    });
                }
                ConflictPolicy::CascadeDefer { .. }
                | ConflictPolicy::Custom { .. }
                | ConflictPolicy::EscalateToDlq => {}
            }
        }

        let action = match renames.len() {
            0 => ResolvedAction::OverwriteExisting,
            1 => renames.swap_remove(0),
            _ => ResolvedAction::Multiple(renames),
        };
        Ok(PolicyResolution::AutoResolved(action))
    }

    /// Validate with declarative policy resolution.
    ///
    /// This is the new core validation method. It attempts to resolve violations
    /// via policy before falling back to the DLQ.
    ///
    /// # Arguments
    ///
    /// * `state` — current CRDT state
    /// * `change` — proposed change
    /// * `incoming` — source peer ID, auth context, raw delta bytes, and HLC timestamp
    /// * `crs` — coordinate reference system context
    ///
    /// Returns:
    /// - `Ok(PolicyResolution::AutoResolved(_))` if all violations auto-fixed by policy
    /// - `Ok(PolicyResolution::Deferred { .. })` if deferred for retry (entry already enqueued)
    /// - `Ok(PolicyResolution::WebhookRequired { .. })` if webhook call needed (caller's responsibility)
    /// - `Ok(PolicyResolution::Escalate)` if escalating to DLQ (entry already enqueued)
    /// - `Err(_)` if an internal error occurred or the DLQ / deferred queue is full
    pub fn validate_with_policy(
        &mut self,
        state: &impl RowLookup,
        change: &ProposedChange,
        incoming: IncomingDelta,
        crs: &nodedb_crs::CrsContext<'_>,
    ) -> Result<PolicyResolution> {
        // A reserved-field write is refused outright. No conflict policy
        // resolves it.
        crate::reserved_fields::refuse_reserved_fields(
            &change.collection,
            change.fields.iter().map(|(name, _)| name.as_str()),
        )?;
        match self.validate(state, change, crs) {
            ValidationOutcome::Accepted => {
                // No violation; return synthetic "auto-resolved" to maintain API consistency
                Ok(PolicyResolution::AutoResolved(
                    ResolvedAction::OverwriteExisting,
                ))
            }
            ValidationOutcome::Rejected(violations) => {
                self.resolve_rejected_violations(change, incoming, violations)
            }
            ValidationOutcome::EvalError {
                constraint_name,
                error,
            } => {
                // An unevaluable predicate (division/modulo by zero)
                // is NOT a resolvable conflict — it must never be
                // handed to a declarative policy, which would "resolve" a delta
                // the server cannot actually evaluate. Escalate straight to the
                // DLQ (fails closed) regardless of the collection's configured
                // policy, mirroring `EscalateToDlq` but for an eval error.
                let IncomingDelta {
                    peer_id,
                    auth,
                    delta_bytes,
                    ..
                } = incoming;
                let constraint = self.resolve_constraint(&change.collection, &constraint_name);
                let reason = format!("CHECK `{constraint_name}` failed to evaluate: {error}");
                let hint = CompensationHint::ManualIntervention {
                    reason: reason.clone(),
                };
                self.dlq
                    .enqueue(crate::dead_letter::EnqueueDeadLetterArgs {
                        peer_id,
                        user_id: auth.user_id,
                        tenant_id: auth.tenant_id,
                        delta: delta_bytes,
                        constraint: &constraint,
                        reason: reason.clone(),
                        hint: hint.clone(),
                    })?;
                tracing::warn!(
                    constraint = %constraint_name,
                    collection = %change.collection,
                    %error,
                    "CRDT CHECK predicate raised an evaluation error; escalated to DLQ"
                );
                Ok(PolicyResolution::Escalate {
                    violations: vec![Violation {
                        constraint_name,
                        reason,
                        hint,
                    }],
                })
            }
        }
    }
}

fn order_violations(
    classified: Vec<(Violation, Constraint, ConflictPolicy)>,
    primary: impl Fn(&ConflictPolicy) -> bool,
) -> Vec<Violation> {
    let mut head = Vec::new();
    let mut tail = Vec::new();
    for (v, _, p) in classified {
        if primary(&p) {
            head.push(v);
        } else {
            tail.push(v);
        }
    }
    head.extend(tail);
    head
}

fn format_rename_base(value: &loro::LoroValue) -> String {
    match value {
        loro::LoroValue::String(s) => s.to_string(),
        loro::LoroValue::I64(n) => n.to_string(),
        loro::LoroValue::Double(f) => f.to_string(),
        loro::LoroValue::Bool(b) => b.to_string(),
        other => format!("{other:?}"),
    }
}

#[cfg(test)]
mod tests {
    use loro::LoroValue;

    use super::*;
    use crate::CrdtAuthContext;
    use crate::constraint::ConstraintSet;
    use crate::state::CrdtState;

    fn setup() -> (CrdtState, ConstraintSet) {
        let state = CrdtState::new(1).unwrap();
        let mut cs = ConstraintSet::new();
        cs.add_unique("users_email_unique", "users", "email");
        cs.add_not_null("users_name_nn", "users", "name");
        cs.add_foreign_key("posts_author_fk", "posts", "author_id", "users", "id");
        (state, cs)
    }

    #[test]
    fn validate_with_policy_last_writer_wins() {
        let (state, cs) = setup();
        let mut policies = crate::policy::PolicyRegistry::new();
        policies.set("users", crate::policy::CollectionPolicy::ephemeral());

        let mut policy = crate::policy::CollectionPolicy::ephemeral();
        policy.not_null = crate::policy::ConflictPolicy::LastWriterWins;
        policies.set("users", policy);

        let mut validator = Validator::new_with_policies(cs, 100, policies, 100);

        let change = ProposedChange {
            collection: "users".into(),
            row_id: "u1".into(),
            surrogate: nodedb_types::Surrogate::ZERO,
            fields: vec![("email".into(), LoroValue::String("a@b.com".into()))],
        };

        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64;

        let resolution = validator
            .validate_with_policy(
                &state,
                &change,
                IncomingDelta {
                    peer_id: 42,
                    auth: CrdtAuthContext::default(),
                    delta_bytes: b"delta".to_vec(),
                    hlc_timestamp: now,
                },
                &nodedb_crs::CrsContext::builtin_only(),
            )
            .unwrap();

        assert!(matches!(
            resolution,
            PolicyResolution::AutoResolved(ResolvedAction::OverwriteExisting)
        ));
    }

    #[test]
    fn validate_with_policy_rename_suffix() {
        let (state, cs) = setup();
        let mut policies = crate::policy::PolicyRegistry::new();
        let mut policy = crate::policy::CollectionPolicy::ephemeral();
        policy.unique = crate::policy::ConflictPolicy::RenameSuffix;
        policies.set("users", policy);

        let mut validator = Validator::new_with_policies(cs, 100, policies, 100);

        state
            .upsert(
                "users",
                "u1",
                &[
                    ("name", LoroValue::String("Alice".into())),
                    ("email", LoroValue::String("alice@example.com".into())),
                ],
            )
            .unwrap();

        let change = ProposedChange {
            collection: "users".into(),
            row_id: "u2".into(),
            surrogate: nodedb_types::Surrogate::ZERO,
            fields: vec![
                ("name".into(), LoroValue::String("Bob".into())),
                (
                    "email".into(),
                    LoroValue::String("alice@example.com".into()),
                ),
            ],
        };

        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64;

        let resolution = validator
            .validate_with_policy(
                &state,
                &change,
                IncomingDelta {
                    peer_id: 42,
                    auth: CrdtAuthContext::default(),
                    delta_bytes: b"delta".to_vec(),
                    hlc_timestamp: now,
                },
                &nodedb_crs::CrsContext::builtin_only(),
            )
            .unwrap();

        match resolution {
            PolicyResolution::AutoResolved(ResolvedAction::RenamedField { field, new_value }) => {
                assert_eq!(field, "email");
                assert!(new_value.contains("_1"));
            }
            _ => panic!("expected RenamedField resolution"),
        }
    }

    #[test]
    fn validate_with_policy_cascade_defer() {
        let (state, cs) = setup();
        let mut policies = crate::policy::PolicyRegistry::new();
        let mut policy = crate::policy::CollectionPolicy::ephemeral();
        policy.foreign_key = crate::policy::ConflictPolicy::CascadeDefer {
            max_retries: 3,
            ttl_secs: 60,
        };
        policies.set("posts", policy);

        let mut validator = Validator::new_with_policies(cs, 100, policies, 100);

        let change = ProposedChange {
            collection: "posts".into(),
            row_id: "p1".into(),
            surrogate: nodedb_types::Surrogate::ZERO,
            fields: vec![("author_id".into(), LoroValue::String("u1".into()))],
        };

        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64;

        let resolution = validator
            .validate_with_policy(
                &state,
                &change,
                IncomingDelta {
                    peer_id: 42,
                    auth: CrdtAuthContext::default(),
                    delta_bytes: b"delta".to_vec(),
                    hlc_timestamp: now,
                },
                &nodedb_crs::CrsContext::builtin_only(),
            )
            .unwrap();

        match resolution {
            PolicyResolution::Deferred {
                retry_after_ms,
                attempt,
                ..
            } => {
                assert_eq!(attempt, 0);
                assert_eq!(retry_after_ms, 500);
            }
            _ => panic!("expected Deferred resolution"),
        }

        assert_eq!(validator.deferred().len(), 1);
    }

    #[test]
    fn validate_with_policy_escalate_to_dlq() {
        let (state, cs) = setup();
        let mut policies = crate::policy::PolicyRegistry::new();
        let mut policy = crate::policy::CollectionPolicy::ephemeral();
        policy.not_null = crate::policy::ConflictPolicy::EscalateToDlq;
        policies.set("users", policy);

        let mut validator = Validator::new_with_policies(cs, 100, policies, 100);

        let change = ProposedChange {
            collection: "users".into(),
            row_id: "u1".into(),
            surrogate: nodedb_types::Surrogate::ZERO,
            fields: vec![("email".into(), LoroValue::String("a@b.com".into()))],
        };

        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64;

        let resolution = validator
            .validate_with_policy(
                &state,
                &change,
                IncomingDelta {
                    peer_id: 42,
                    auth: CrdtAuthContext::default(),
                    delta_bytes: b"delta".to_vec(),
                    hlc_timestamp: now,
                },
                &nodedb_crs::CrsContext::builtin_only(),
            )
            .unwrap();

        assert!(matches!(resolution, PolicyResolution::Escalate { .. }));
        assert_eq!(validator.dlq().len(), 1);
    }

    #[test]
    fn validate_with_policy_evaluates_all_violations_escalates_on_second() {
        let mut cs = ConstraintSet::new();
        cs.add_unique("users_email_unique", "users", "email");
        cs.add_not_null("users_name_nn", "users", "name");
        let state = CrdtState::new(1).unwrap();
        state
            .upsert(
                "users",
                "u1",
                &[
                    ("name", LoroValue::String("Alice".into())),
                    ("email", LoroValue::String("alice@example.com".into())),
                ],
            )
            .unwrap();

        let mut policies = crate::policy::PolicyRegistry::new();
        let mut policy = crate::policy::CollectionPolicy::ephemeral();
        policy.unique = ConflictPolicy::RenameSuffix;
        policy.not_null = ConflictPolicy::EscalateToDlq;
        policies.set("users", policy);

        let mut validator = Validator::new_with_policies(cs, 100, policies, 100);
        // First violation (users_email_unique) would auto-resolve via RenameSuffix;
        // second violation (users_name_nn) escalates to DLQ.
        let change = ProposedChange {
            collection: "users".into(),
            row_id: "u2".into(),
            surrogate: nodedb_types::Surrogate::ZERO,
            fields: vec![(
                "email".into(),
                LoroValue::String("alice@example.com".into()),
            )],
        };

        let resolution = validator
            .validate_with_policy(
                &state,
                &change,
                IncomingDelta {
                    peer_id: 7,
                    auth: CrdtAuthContext::default(),
                    delta_bytes: b"delta".to_vec(),
                    hlc_timestamp: 10,
                },
                &nodedb_crs::CrsContext::builtin_only(),
            )
            .unwrap();

        match resolution {
            PolicyResolution::Escalate { violations } => {
                assert_eq!(violations.len(), 2);
                assert_eq!(violations[0].constraint_name, "users_name_nn");
                assert_eq!(violations[1].constraint_name, "users_email_unique");
            }
            other => panic!("expected Escalate resolution, got {other:?}"),
        }
        assert_eq!(validator.dlq().len(), 1);
        assert_eq!(
            validator.dlq().peek().unwrap().violated_constraint,
            "users_name_nn"
        );
        assert_eq!(validator.deferred().len(), 0);
    }

    #[test]
    fn validate_with_policy_evaluates_all_violations_defers_on_second() {
        let mut cs = ConstraintSet::new();
        cs.add_unique("posts_slug_unique", "posts", "slug");
        cs.add_foreign_key("posts_author_fk", "posts", "author_id", "users", "id");
        let state = CrdtState::new(1).unwrap();
        state
            .upsert(
                "posts",
                "p1",
                &[
                    ("slug", LoroValue::String("hello".into())),
                    ("author_id", LoroValue::String("u1".into())),
                ],
            )
            .unwrap();

        let mut policies = crate::policy::PolicyRegistry::new();
        let mut policy = crate::policy::CollectionPolicy::ephemeral();
        policy.unique = ConflictPolicy::RenameSuffix;
        policy.foreign_key = ConflictPolicy::CascadeDefer {
            max_retries: 2,
            ttl_secs: 30,
        };
        policies.set("posts", policy);

        let mut validator = Validator::new_with_policies(cs, 100, policies, 100);
        let change = ProposedChange {
            collection: "posts".into(),
            row_id: "p2".into(),
            surrogate: nodedb_types::Surrogate::ZERO,
            fields: vec![
                ("slug".into(), LoroValue::String("hello".into())),
                ("author_id".into(), LoroValue::String("missing-u".into())),
            ],
        };

        let resolution = validator
            .validate_with_policy(
                &state,
                &change,
                IncomingDelta {
                    peer_id: 9,
                    auth: CrdtAuthContext::default(),
                    delta_bytes: b"delta".to_vec(),
                    hlc_timestamp: 20,
                },
                &nodedb_crs::CrsContext::builtin_only(),
            )
            .unwrap();

        match resolution {
            PolicyResolution::Deferred { violations, .. } => {
                assert_eq!(violations.len(), 2);
                assert_eq!(violations[0].constraint_name, "posts_author_fk");
                assert_eq!(violations[1].constraint_name, "posts_slug_unique");
            }
            other => panic!("expected Deferred resolution, got {other:?}"),
        }
        assert_eq!(validator.deferred().len(), 1);
    }

    #[test]
    fn validate_with_policy_multiple_renames_collects_all_actions() {
        let mut cs = ConstraintSet::new();
        cs.add_unique("users_email_unique", "users", "email");
        cs.add_unique("users_handle_unique", "users", "handle");
        let state = CrdtState::new(1).unwrap();
        state
            .upsert(
                "users",
                "u1",
                &[
                    ("email", LoroValue::String("alice@example.com".into())),
                    ("handle", LoroValue::String("alice".into())),
                ],
            )
            .unwrap();

        let mut policies = crate::policy::PolicyRegistry::new();
        let mut policy = crate::policy::CollectionPolicy::ephemeral();
        policy.unique = ConflictPolicy::RenameSuffix;
        policies.set("users", policy);

        let mut validator = Validator::new_with_policies(cs, 100, policies, 100);
        let change = ProposedChange {
            collection: "users".into(),
            row_id: "u2".into(),
            surrogate: nodedb_types::Surrogate::ZERO,
            fields: vec![
                (
                    "email".into(),
                    LoroValue::String("alice@example.com".into()),
                ),
                ("handle".into(), LoroValue::String("alice".into())),
            ],
        };

        let resolution = validator
            .validate_with_policy(
                &state,
                &change,
                IncomingDelta {
                    peer_id: 11,
                    auth: CrdtAuthContext::default(),
                    delta_bytes: b"delta".to_vec(),
                    hlc_timestamp: 30,
                },
                &nodedb_crs::CrsContext::builtin_only(),
            )
            .unwrap();

        match resolution {
            PolicyResolution::AutoResolved(ResolvedAction::Multiple(actions)) => {
                assert_eq!(actions.len(), 2);
                assert!(matches!(
                    &actions[0],
                    ResolvedAction::RenamedField { field, new_value }
                    if field == "email" && new_value == "alice@example.com_1"
                ));
                assert!(matches!(
                    &actions[1],
                    ResolvedAction::RenamedField { field, new_value }
                    if field == "handle" && new_value == "alice_1"
                ));
            }
            other => panic!("expected AutoResolved(Multiple), got {other:?}"),
        }
    }

    #[test]
    fn validate_with_policy_cascade_defer_rejects_when_deferred_queue_full() {
        let (state, cs) = setup();
        let mut policies = crate::policy::PolicyRegistry::new();
        let mut policy = crate::policy::CollectionPolicy::ephemeral();
        policy.foreign_key = ConflictPolicy::CascadeDefer {
            max_retries: 3,
            ttl_secs: 60,
        };
        policies.set("posts", policy);

        let mut validator = Validator::new_with_policies(cs, 100, policies, 1);

        let first = ProposedChange {
            collection: "posts".into(),
            row_id: "p1".into(),
            surrogate: nodedb_types::Surrogate::ZERO,
            fields: vec![("author_id".into(), LoroValue::String("missing-1".into()))],
        };
        let second = ProposedChange {
            collection: "posts".into(),
            row_id: "p2".into(),
            surrogate: nodedb_types::Surrogate::ZERO,
            fields: vec![("author_id".into(), LoroValue::String("missing-2".into()))],
        };

        let res1 = validator
            .validate_with_policy(
                &state,
                &first,
                IncomingDelta {
                    peer_id: 1,
                    auth: CrdtAuthContext::default(),
                    delta_bytes: b"d1".to_vec(),
                    hlc_timestamp: 10,
                },
                &nodedb_crs::CrsContext::builtin_only(),
            )
            .unwrap();
        assert!(matches!(res1, PolicyResolution::Deferred { .. }));
        assert_eq!(validator.deferred().len(), 1);

        // Overflowing the deferred queue must return DeferredQueueFull rather
        // than silently evicting the first deferred delta.
        let err = validator
            .validate_with_policy(
                &state,
                &second,
                IncomingDelta {
                    peer_id: 2,
                    auth: CrdtAuthContext::default(),
                    delta_bytes: b"d2".to_vec(),
                    hlc_timestamp: 20,
                },
                &nodedb_crs::CrsContext::builtin_only(),
            )
            .unwrap_err();
        assert!(matches!(
            err,
            crate::error::CrdtError::DeferredQueueFull {
                capacity: 1,
                pending: 1,
            }
        ));
        assert_eq!(validator.deferred().len(), 1);
    }
}
