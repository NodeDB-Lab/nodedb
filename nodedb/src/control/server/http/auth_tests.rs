use super::*;
use crate::control::security::auth_context::{AuthContext, AuthStatus};
use crate::control::security::deny::{DenyCodes, DenyMode};
use crate::control::security::identity::{AuthMethod, AuthenticatedIdentity, DatabaseSet, Role};
use crate::types::TenantId;

fn auth_context() -> AuthContext {
    let identity = AuthenticatedIdentity::new_regular(
        42,
        "alice",
        TenantId::new(7),
        AuthMethod::ScramSha256,
        vec![Role::ReadWrite],
        None,
        DatabaseSet::All,
    );
    let mut context = AuthContext::from_identity(&identity, "s_http_test".into());
    context.email = Some("alice@example.test".into());
    context.org_id = Some("org-7".into());
    context.org_ids = vec!["org-7".into()];
    context.groups = vec!["engineering".into()];
    context.permissions = vec!["documents:read".into()];
    context.status = AuthStatus::Restricted;
    context.metadata.insert("plan".into(), "pro".into());
    context.auth_time = Some(1_700_000_000);
    context.database_id = Some(nodedb_types::id::DatabaseId::new(9));
    context
}

fn headers(value: &str) -> HeaderMap {
    let mut headers = HeaderMap::new();
    headers.insert("x-on-deny", value.parse().expect("valid header value"));
    headers
}

fn assert_authorization_fields_unchanged(before: &AuthContext, after: &AuthContext) {
    assert_eq!(after.id, before.id);
    assert_eq!(after.username, before.username);
    assert_eq!(after.email, before.email);
    assert_eq!(after.tenant_id, before.tenant_id);
    assert_eq!(after.org_id, before.org_id);
    assert_eq!(after.org_ids, before.org_ids);
    assert_eq!(after.roles, before.roles);
    assert_eq!(after.groups, before.groups);
    assert_eq!(after.permissions, before.permissions);
    assert_eq!(after.status, before.status);
    assert_eq!(after.metadata, before.metadata);
    assert_eq!(after.auth_method, before.auth_method);
    assert_eq!(after.auth_time, before.auth_time);
    assert_eq!(after.session_id, before.session_id);
    assert_eq!(after.database_id, before.database_id);
}

#[test]
fn x_on_deny_silent_accepts_trimmed_case_insensitive_token() {
    let context = auth_context();
    let result = apply_on_deny_header(&headers("  sIlEnT  "), context.clone());

    assert_eq!(result.on_deny_override, Some(DenyMode::Silent));
    assert_authorization_fields_unchanged(&context, &result);
}

#[test]
fn x_on_deny_error_uses_server_owned_generic_rls_response() {
    let context = auth_context();
    let result = apply_on_deny_header(&headers("  ErRoR  "), context.clone());

    match result.on_deny_override {
        Some(DenyMode::Error(ref error)) => {
            assert_eq!(error.code, DenyCodes::RLS_READ_DENIED);
            assert_eq!(error.message, "Access denied by row-level security policy");
            assert_eq!(error.detail, None);
        }
        other => panic!("expected generic error override, got {other:?}"),
    }
    assert_authorization_fields_unchanged(&context, &result);
}

#[test]
fn x_on_deny_parameterized_error_cannot_inject_response_content() {
    let mut context = auth_context();
    context.on_deny_override = Some(DenyMode::Silent);
    let result = apply_on_deny_header(
        &headers("ERROR 'CLIENT_CODE' MESSAGE 'client-controlled message'"),
        context.clone(),
    );

    assert_eq!(result.on_deny_override, context.on_deny_override);
    assert_authorization_fields_unchanged(&context, &result);
}

fn api_status(error: crate::Error) -> StatusCode {
    ApiError::from(error).into_response().status()
}

/// Every error takes the status the gateway mapping gives it.
#[test]
fn api_errors_take_the_gateway_status() {
    use crate::types::{RequestId, VShardId};

    let cases = [
        (
            crate::Error::DataPlane(crate::bridge::envelope::ErrorCode::NotFound),
            StatusCode::NOT_FOUND,
        ),
        (
            crate::Error::DeadlineExceeded {
                request_id: RequestId::new(1),
            },
            StatusCode::GATEWAY_TIMEOUT,
        ),
        (
            crate::Error::NotLeader {
                vshard_id: VShardId::new(1),
                leader_node: 2,
                leader_addr: "10.0.0.1:9000".into(),
                leader_term: 3,
            },
            StatusCode::SERVICE_UNAVAILABLE,
        ),
        (
            crate::Error::ConflictRetry {
                collection: "orders".into(),
                document_id: "o1".into(),
            },
            StatusCode::CONFLICT,
        ),
        (
            crate::Error::CollectionNotFound {
                tenant_id: TenantId::new(1),
                collection: "orders".into(),
            },
            StatusCode::NOT_FOUND,
        ),
        (
            crate::Error::RejectedAuthz {
                tenant_id: TenantId::new(1),
                resource: "orders".into(),
            },
            StatusCode::FORBIDDEN,
        ),
        (
            crate::Error::BadRequest {
                detail: "bad".into(),
            },
            StatusCode::BAD_REQUEST,
        ),
    ];
    for (error, expected) in cases {
        let label = format!("{error:?}");
        let gateway = crate::control::gateway::GatewayErrorMap::to_http(&error).0;
        let status = api_status(error);
        assert_eq!(status, expected, "{label}");
        assert_eq!(status.as_u16(), gateway, "{label}");
    }
}

/// A rate refusal keeps its 429 and carries its `Retry-After` hint.
#[test]
fn a_rate_refusal_carries_retry_after() {
    let response = ApiError::from(crate::Error::RateExceeded {
        gate: "write".into(),
        detail: "over budget".into(),
        retry_after_ms: 1500,
    })
    .into_response();
    assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(
        response
            .headers()
            .get("Retry-After")
            .and_then(|value| value.to_str().ok()),
        Some("2")
    );
}

fn retry_after(response: &Response) -> Option<&str> {
    response
        .headers()
        .get(axum::http::header::RETRY_AFTER)
        .and_then(|value| value.to_str().ok())
}

/// A dispatch capacity refusal answers 503 with `Retry-After` and the
/// `SERVER_OVERLOAD` code, raised locally or relayed from a core.
#[tokio::test]
async fn a_capacity_refusal_is_503_with_retry_after_and_its_code() {
    let errors = [
        crate::Error::DispatchCapacity {
            scope: crate::DispatchCapacityScope::TenantInflight {
                tenant_id: TenantId::new(1),
                inflight: 4,
                cap: 4,
            },
        },
        crate::Error::DataPlane(crate::bridge::envelope::ErrorCode::DispatchCapacity {
            reason: "core 0 queue is full at 4 requests".into(),
        }),
    ];
    for error in errors {
        let label = format!("{error:?}");
        let response = ApiError::from(error).into_response();
        assert_eq!(
            response.status(),
            StatusCode::SERVICE_UNAVAILABLE,
            "{label}"
        );
        assert_eq!(retry_after(&response), Some("1"), "{label}");
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("read response body");
        let json: serde_json::Value = serde_json::from_slice(&body).expect("valid JSON body");
        assert_eq!(
            json["code"],
            nodedb_types::error::ErrorCode::SERVER_OVERLOAD.to_string(),
            "{label}"
        );
    }
}

/// A coded `SERVER_OVERLOAD` answer carries `Retry-After`. Another code
/// does not.
#[test]
fn only_a_coded_overload_carries_retry_after() {
    let overload = ApiError::Coded {
        status: StatusCode::SERVICE_UNAVAILABLE,
        message: "busy".into(),
        code: nodedb_types::error::ErrorCode::SERVER_OVERLOAD,
        cause: None,
    }
    .into_response();
    assert_eq!(retry_after(&overload), Some("1"));

    let internal = ApiError::Coded {
        status: StatusCode::INTERNAL_SERVER_ERROR,
        message: "boom".into(),
        code: nodedb_types::error::ErrorCode::INTERNAL,
        cause: None,
    }
    .into_response();
    assert_eq!(retry_after(&internal), None);
}

/// Each overload answer counts once under `http`. Another answer does
/// not count.
#[test]
fn an_overload_answer_counts_under_http() {
    use crate::control::metrics::{OverloadProtocol, overload_responses};
    let before = overload_responses().sent(OverloadProtocol::Http);

    let _ = ApiError::from(crate::Error::DispatchCapacity {
        scope: crate::DispatchCapacityScope::QueueFull {
            core_id: 0,
            capacity: 4,
        },
    })
    .into_response();
    assert_eq!(
        overload_responses().sent(OverloadProtocol::Http),
        before + 1
    );

    let _ = ApiError::Coded {
        status: StatusCode::SERVICE_UNAVAILABLE,
        message: "busy".into(),
        code: nodedb_types::error::ErrorCode::SERVER_OVERLOAD,
        cause: None,
    }
    .into_response();
    assert_eq!(
        overload_responses().sent(OverloadProtocol::Http),
        before + 2
    );

    let _ = ApiError::from(crate::Error::Internal {
        detail: "boom".into(),
    })
    .into_response();
    assert_eq!(
        overload_responses().sent(OverloadProtocol::Http),
        before + 2
    );
}

#[test]
fn x_on_deny_malformed_value_is_ignored() {
    let context = auth_context();
    let result = apply_on_deny_header(&headers("ERROR=custom"), context.clone());

    assert_eq!(result.on_deny_override, None);
    assert_authorization_fields_unchanged(&context, &result);
}
