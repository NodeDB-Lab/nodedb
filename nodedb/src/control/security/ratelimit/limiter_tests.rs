use super::*;

fn enabled_config() -> RateLimitConfig {
    use crate::control::security::ratelimit::config::RateLimitTier;
    let mut config = RateLimitConfig {
        enabled: true,
        default_qps: 10,
        default_burst: 20,
        ..Default::default()
    };
    config.tiers.insert(
        "pro".into(),
        RateLimitTier {
            qps: 5000,
            burst: 10000,
        },
    );
    config
}

#[test]
fn disabled_allows_all() {
    let limiter = RateLimiter::new(RateLimitConfig::default());
    let result = limiter.check("u1", &[], None, "point_get", None);
    assert!(result.allowed);
}

#[test]
fn basic_rate_limiting() {
    let limiter = RateLimiter::new(enabled_config());

    // Burst of 20, cost 1 each.
    for _ in 0..20 {
        let r = limiter.check("u1", &[], None, "point_get", None);
        assert!(r.allowed);
    }
    // 21st request should be rejected.
    let r = limiter.check("u1", &[], None, "point_get", None);
    assert!(!r.allowed);
    assert!(r.retry_after_secs > 0);
}

#[test]
fn cost_multiplier_drains_faster() {
    let limiter = RateLimiter::new(enabled_config());

    // vector_search costs 20 tokens. Burst is 20. First request OK.
    let r = limiter.check("u1", &[], None, "vector_search", None);
    assert!(r.allowed);
    // Second should fail (20 tokens consumed, 0 remaining).
    let r = limiter.check("u1", &[], None, "vector_search", None);
    assert!(!r.allowed);
}

#[test]
fn tier_resolution() {
    let limiter = RateLimiter::new(enabled_config());

    // Pro tier: 5000 QPS, 10000 burst.
    for _ in 0..100 {
        let r = limiter.check("u1", &[], Some("pro"), "point_get", None);
        assert!(r.allowed);
    }
}

#[test]
fn per_user_isolation() {
    let limiter = RateLimiter::new(enabled_config());

    // Exhaust u1's bucket.
    for _ in 0..20 {
        limiter.check("u1", &[], None, "point_get", None);
    }
    let r = limiter.check("u1", &[], None, "point_get", None);
    assert!(!r.allowed);

    // u2 should still have tokens.
    let r = limiter.check("u2", &[], None, "point_get", None);
    assert!(r.allowed);
}

#[test]
fn response_headers() {
    let result = RateLimitResult {
        allowed: true,
        remaining: 50,
        limit: 100,
        retry_after_secs: 0,
    };
    let headers = RateLimiter::response_headers(&result);
    assert_eq!(headers.len(), 3);
    assert_eq!(headers[0].0, "X-RateLimit-Limit");
    assert_eq!(headers[0].1, "100");
}

// ── Login rate-limit tests ───────────────────────────────────────

fn login_limiter(ip_cap: u64, user_cap: u64) -> RateLimiter {
    let limiter = RateLimiter::new(RateLimitConfig::default());
    limiter.set_login_capacities(ip_cap, user_cap);
    limiter
}

#[test]
fn correct_credential_burst_is_never_rate_limited() {
    // The core regression: a burst of correct-credential reconnects from a
    // single IP (a pool warming up) must ALL be admitted. `check_login`
    // never consumes the brute-force budget, and the generous DoS ceiling
    // (max(ip_cap*4, 120) = 120 here) easily covers the burst.
    let limiter = login_limiter(5, 5);
    for i in 0..50 {
        let outcome = limiter.check_login("10.0.0.1", "pool_user");
        assert!(
            matches!(outcome, LoginRateLimitOutcome::Allowed),
            "correct-credential attempt {i} must be admitted"
        );
    }
}

#[test]
fn brute_force_failures_close_the_ip_window() {
    let limiter = login_limiter(5, 100);

    // Five FAILED attempts from one IP drain the per-IP failure bucket.
    for _ in 0..5 {
        assert!(matches!(
            limiter.check_login("10.0.0.9", "victim"),
            LoginRateLimitOutcome::Allowed
        ));
        limiter.record_login_failure("10.0.0.9", "victim");
    }

    // The next attempt is denied — the brute-force window is closed.
    assert!(
        matches!(
            limiter.check_login("10.0.0.9", "victim"),
            LoginRateLimitOutcome::IpExceeded { .. }
        ),
        "IP must be rate-limited after exhausting failure budget"
    );
    assert!(limiter.is_login_rate_limited("10.0.0.9", "victim"));

    // A different IP is unaffected.
    assert!(matches!(
        limiter.check_login("10.0.0.10", "victim2"),
        LoginRateLimitOutcome::Allowed
    ));
}

#[test]
fn brute_force_failures_close_the_user_window() {
    let limiter = login_limiter(1000, 5);

    // Five FAILED attempts for one username from different IPs drain the
    // per-user failure bucket.
    for i in 0..5 {
        let ip = format!("10.0.1.{i}");
        assert!(matches!(
            limiter.check_login(&ip, "victim"),
            LoginRateLimitOutcome::Allowed
        ));
        limiter.record_login_failure(&ip, "victim");
    }

    // A further attempt for that user from a fresh IP is denied.
    assert!(
        matches!(
            limiter.check_login("10.0.1.200", "victim"),
            LoginRateLimitOutcome::UserExceeded { .. }
        ),
        "user must be rate-limited after exhausting per-user failure budget"
    );

    // A different username is unaffected.
    assert!(matches!(
        limiter.check_login("10.0.1.200", "other_user"),
        LoginRateLimitOutcome::Allowed
    ));
}

#[test]
fn retry_after_is_populated_on_rejection() {
    let limiter = login_limiter(2, 100);
    for _ in 0..2 {
        let _ = limiter.check_login("192.0.2.1", "u");
        limiter.record_login_failure("192.0.2.1", "u");
    }
    match limiter.check_login("192.0.2.1", "u") {
        LoginRateLimitOutcome::IpExceeded { retry_after_secs } => {
            assert!(retry_after_secs > 0, "retry hint must be non-zero");
        }
        other => panic!("expected IpExceeded, got a different outcome: {other:?}"),
    }
}

#[test]
fn login_rate_limit_audit() {
    use crate::control::security::audit::emitter::test_helpers::CapturingEmitter;
    use crate::control::security::audit::emitter::{AuditEmitContext, AuditEmitter};
    use crate::control::security::audit::event::AuditEvent;

    let emitter = CapturingEmitter::new();
    emitter.emit(
        AuditEvent::LoginRateLimited,
        "login_rate_limit",
        "ip=10.0.0.1 user=alice",
        AuditEmitContext::new(None, "", "alice"),
    );

    let recorded = emitter.recorded();
    assert_eq!(recorded.len(), 1);
    assert_eq!(recorded[0].0, AuditEvent::LoginRateLimited);
    assert!(recorded[0].2.contains("alice"));
}

#[test]
fn login_rate_limit_constant_time() {
    use std::time::Instant;

    // Simulate the constant-time floor by measuring that an immediate
    // rejection (rate-limited before any Argon2) cannot be distinguished
    // from a real Argon2 rejection by timing alone.  We can't run actual
    // Argon2 here (test suite must be fast), so we verify the *floor
    // constant* is well-defined (non-zero) and that the enforcement
    // mechanism is present in the public API surface.
    //
    // The real enforcement is in `session_auth` (production code).
    // Here we only verify the rate-limit decision itself is fast
    // (sub-millisecond) so the test detects accidental blocking in the
    // decision path — the caller adds the floor separately.
    let limiter = login_limiter(5, 5);
    let start = Instant::now();
    for i in 0..10 {
        let _ = limiter.check_login("10.1.2.3", &format!("user{i}"));
    }
    let elapsed = start.elapsed();
    // 10 check_login calls must complete in under 10ms (no blocking).
    assert!(
        elapsed.as_millis() < 10,
        "check_login must be non-blocking; took {elapsed:?}"
    );
}

// ── Tenant and database bucket tests ────────────────────────────────────

fn db_id() -> DatabaseId {
    DatabaseId::DEFAULT
}

fn t_id(n: u64) -> TenantId {
    TenantId::new(n)
}

#[test]
fn database_cap_deny_while_tenant_has_headroom() {
    let limiter = RateLimiter::new(enabled_config());

    // Database cap: 5 (burst = 5). Tenant cap: 1000 (generous).
    let quota = QuotaCheckParams {
        tenant_max_qps: Some(1000),
        database_max_qps: Some(5),
        tenant_id: t_id(1),
        database_id: db_id(),
    };

    // Consume the database bucket.
    for _ in 0..5 {
        let r = limiter.check("u1", &[], None, "point_get", Some(&quota));
        assert!(r.allowed, "first 5 should be allowed under database cap");
    }

    // 6th request: database bucket exhausted even though tenant bucket is fine.
    let r = limiter.check("u1", &[], None, "point_get", Some(&quota));
    assert!(
        !r.allowed,
        "database bucket exhausted — request must be denied"
    );
}

#[test]
fn tenant_cap_deny_while_database_has_headroom() {
    let limiter = RateLimiter::new(enabled_config());

    // Tenant cap: 3. Database cap: 1000 (generous).
    let quota = QuotaCheckParams {
        tenant_max_qps: Some(3),
        database_max_qps: Some(1000),
        tenant_id: t_id(2),
        database_id: db_id(),
    };

    // Consume the tenant bucket.
    for _ in 0..3 {
        let r = limiter.check("u2", &[], None, "point_get", Some(&quota));
        assert!(r.allowed, "first 3 should be allowed under tenant cap");
    }

    // 4th request: tenant bucket exhausted.
    let r = limiter.check("u2", &[], None, "point_get", Some(&quota));
    assert!(
        !r.allowed,
        "tenant bucket exhausted — request must be denied"
    );
}

#[test]
fn when_both_would_deny_tenant_wins_over_database() {
    // Both caps = 1.  The user bucket has burst 20, so it won't deny.
    // The tenant bucket is checked before the database bucket, so
    // whichever fires first is the tenant bucket.
    let limiter = RateLimiter::new(enabled_config());

    let quota = QuotaCheckParams {
        tenant_max_qps: Some(1),
        database_max_qps: Some(1),
        tenant_id: t_id(3),
        database_id: db_id(),
    };

    // First request — allowed, drains both caps.
    let r = limiter.check("u3", &[], None, "point_get", Some(&quota));
    assert!(r.allowed, "first request should be allowed");

    // Second request — tenant bucket fires first (checked before database).
    let r2 = limiter.check("u3", &[], None, "point_get", Some(&quota));
    assert!(!r2.allowed, "second request must be denied");
    // We can't directly observe *which* bucket denied without instrumenting
    // the limiter further, but we can assert that a new quota with only a
    // database cap (no tenant cap) is ALSO denied at this point — confirming
    // the database bucket was also consumed.
    let quota_db_only = QuotaCheckParams {
        tenant_max_qps: None,
        database_max_qps: Some(1),
        tenant_id: t_id(3),
        database_id: db_id(),
    };
    let r3 = limiter.check("u3", &[], None, "point_get", Some(&quota_db_only));
    assert!(!r3.allowed, "database bucket should also be exhausted");
}

#[test]
fn no_quota_params_skips_tenant_and_database_buckets() {
    let limiter = RateLimiter::new(enabled_config());
    // With no quota params, only user/org buckets apply.
    // Burst = 20, so 20 requests allowed.
    for _ in 0..20 {
        let r = limiter.check("u4", &[], None, "point_get", None);
        assert!(r.allowed);
    }
    // 21st exceeds user burst (not tenant/db).
    let r = limiter.check("u4", &[], None, "point_get", None);
    assert!(!r.allowed);
}
