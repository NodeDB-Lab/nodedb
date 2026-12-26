// SPDX-License-Identifier: BUSL-1.1

//! Session-scoped authentication context derived from JWT claims or DB identity.
//!
//! `AuthContext` is the rich session context built after authentication. It
//! carries all claims needed for RLS predicate substitution, scope checks,
//! rate-limit tier resolution, and audit attribution.
//!
//! **Lifecycle**: Built once per session/request in the Control Plane. Passed to
//! the planner for `$auth.*` substitution. Never crosses the SPSC bridge — the
//! Data Plane receives only concrete, substituted `ScanFilter` values.

use std::collections::HashMap;
use std::sync::Arc;

use nodedb_types::conversion::json_to_value;
use nodedb_types::{DatabaseId, Value};

use crate::types::TenantId;

use super::identity::{AuthMethod, AuthenticatedIdentity};
use super::jwks::registry::VerifiedJwtClaims;
use super::jwt::JwtClaims;

/// Account status for access-control decisions.
///
/// Determines what actions a user can perform. Checked after authentication
/// (valid JWT/password) but before authorization (RLS, scopes).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum AuthStatus {
    /// Normal access — all granted permissions apply.
    #[default]
    Active,
    /// Temporarily blocked — all requests denied except status queries.
    Suspended,
    /// Permanently blocked — all requests denied. Requires admin intervention.
    Banned,
    /// Limited access — only permissions in the user's restriction set apply.
    Restricted,
    /// Can read but not write. Used for billing holds / grace periods.
    ReadOnly,
    /// Account awaiting verification — all requests denied.
    PendingVerification,
    /// Account scheduled for deletion — all requests denied.
    PendingDeletion,
    /// Deactivated by an administrator — all requests denied. A purge can
    /// remove the record.
    Deactivated,
}

impl AuthStatus {
    /// Whether this account status permits write / mutating operations.
    pub fn allows_write(self) -> bool {
        self == Self::Active
    }

    /// Whether this status allows an active session (`Active`, `ReadOnly`, `Restricted`).
    pub fn is_active_for_session(self) -> bool {
        matches!(self, Self::Active | Self::ReadOnly | Self::Restricted)
    }

    /// Whether this status blocks all access.
    pub fn is_blocked(self) -> bool {
        matches!(
            self,
            Self::Suspended
                | Self::Banned
                | Self::PendingVerification
                | Self::PendingDeletion
                | Self::Deactivated
        )
    }

    /// Parse a status claim or stored status string fail-closed: unknown values
    /// log a warning and map to [`Self::Suspended`], never [`Self::Active`].
    pub fn from_claim_str(s: &str) -> Self {
        match s.parse::<Self>() {
            Ok(status) => status,
            Err(_) => {
                tracing::warn!(
                    raw_status = %s,
                    "unrecognized auth status; failing closed to suspended"
                );
                Self::Suspended
            }
        }
    }

    /// Return the more restrictive of `self` and `other`.
    pub fn most_restrictive(self, other: Self) -> Self {
        let severity = |s: Self| match s {
            Self::Active => 0u8,
            Self::ReadOnly => 1,
            Self::Restricted => 2,
            Self::PendingVerification => 3,
            Self::Suspended => 4,
            Self::Deactivated => 5,
            Self::PendingDeletion => 6,
            Self::Banned => 7,
        };
        if severity(other) > severity(self) {
            other
        } else {
            self
        }
    }
}

impl std::fmt::Display for AuthStatus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Active => write!(f, "active"),
            Self::Suspended => write!(f, "suspended"),
            Self::Banned => write!(f, "banned"),
            Self::Restricted => write!(f, "restricted"),
            Self::ReadOnly => write!(f, "read_only"),
            Self::PendingVerification => write!(f, "pending_verification"),
            Self::PendingDeletion => write!(f, "pending_deletion"),
            Self::Deactivated => write!(f, "deactivated"),
        }
    }
}

impl std::str::FromStr for AuthStatus {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_lowercase().as_str() {
            "active" => Ok(Self::Active),
            "suspended" => Ok(Self::Suspended),
            "banned" => Ok(Self::Banned),
            "restricted" => Ok(Self::Restricted),
            "read_only" | "readonly" => Ok(Self::ReadOnly),
            "pending_verification" => Ok(Self::PendingVerification),
            "pending_deletion" => Ok(Self::PendingDeletion),
            "deactivated" => Ok(Self::Deactivated),
            other => Err(format!("unknown auth status: '{other}'")),
        }
    }
}

/// Rich session context built from JWT claims or DB user record.
///
/// All `$auth.*` references in RLS predicates resolve against this struct.
/// The planner substitutes `$auth.id` -> `"user_7291"` at plan time so the
/// Data Plane never parses JWT or resolves session variables.
#[derive(Debug, Clone)]
pub struct AuthContext {
    /// Unique user identifier (JWT `sub` or DB user_id).
    pub id: String,
    /// Display username.
    pub username: String,
    /// Email address (if available from claims or DB).
    pub email: Option<String>,
    /// Tenant this session belongs to.
    pub tenant_id: TenantId,
    /// String tenant key (from JWT `tenant_key` claim, e.g. ULID/UUID text).
    pub tenant_key: Option<String>,
    /// Current organization context (from JWT `org_id` or session SET).
    pub org_id: Option<String>,
    /// All organization memberships (from JWT `org_ids` array claim).
    pub org_ids: Vec<String>,
    /// Server-issued superuser authority. This is not derived from role-name
    /// strings and cannot be mutated by claim enrichment.
    is_superuser: bool,
    /// Role names as strings (for RLS predicate matching).
    pub roles: Vec<String>,
    /// Group memberships (from JWT `groups` claim).
    pub groups: Vec<String>,
    /// Granted permissions/scopes (from JWT `permissions` or `scope` claim).
    pub permissions: Vec<String>,
    /// Impersonator identity (from verified JWT `impersonated_by` claim).
    /// Informational only — never elevates roles, tenant, or superuser status.
    pub impersonated_by: Option<String>,
    /// RFC 8693 actor subject (from verified JWT `act.sub` claim).
    /// Informational only — never elevates roles, tenant, or superuser status.
    pub act: Option<String>,
    /// Verified JWT claims snapshot (for SQL `jwt_claim(path)` evaluation).
    /// `None` for non-JWT authentication methods.
    pub jwt_claims: Option<Arc<HashMap<String, serde_json::Value>>>,
    /// Account status.
    pub status: AuthStatus,
    /// Arbitrary key-value metadata from JWT or DB (plan tier, region, etc.).
    ///
    /// Typed rather than stringly: a provider that issues `"seats": 5` or
    /// `"beta": true` must have that survive as `Value::Integer` /
    /// `Value::Bool`, not get silently dropped (string-only) or forced back
    /// to text at read time, which would make numeric/boolean custom claims
    /// unusable in RLS predicates.
    pub metadata: HashMap<String, Value>,
    /// How the user authenticated.
    pub auth_method: AuthMethod,
    /// When the user last authenticated (Unix epoch seconds).
    /// Used for step-up auth: `$auth.auth_time > (now() - 15min)`.
    pub auth_time: Option<u64>,
    /// Opaque session identifier for audit correlation.
    pub session_id: String,
    /// Per-request ON DENY override: `None` = use policy default.
    /// Set via `SET LOCAL nodedb.on_deny = 'error'` (pgwire) or `X-On-Deny: error` (HTTP).
    pub on_deny_override: Option<super::deny::DenyMode>,
    /// The database this session is connected to.
    ///
    /// Populated from the session's active database at request time. Used by
    /// `$auth.database_id` RLS predicates for per-database row isolation.
    /// `None` when the session has no explicit database (cluster-level queries).
    pub database_id: Option<DatabaseId>,
    /// Adaptive-auth risk score for this request, as `$auth.risk_score`.
    ///
    /// Stamped by `RequestAuthScopeBuilder::build` when risk scoring is
    /// enabled and the transport supplied a usable client address. `None`
    /// means "not assessed" — never "zero risk"; predicates referencing
    /// `$auth.risk_score` then resolve to `None` and deny, and the
    /// request-admission gate refuses the request outright.
    pub risk_score: Option<f64>,
}

impl AuthContext {
    /// Build claim-enriched context after JWT verification and provider binding.
    fn from_verified_claims(
        claims: &JwtClaims,
        identity: &AuthenticatedIdentity,
        session_id: String,
    ) -> Self {
        // Extract extended claims from the `extra` map if present.
        let email = claims
            .extra
            .get("email")
            .and_then(|v| v.as_str())
            .map(String::from);
        let tenant_key = claims
            .extra
            .get("tenant_key")
            .and_then(|v| v.as_str())
            .filter(|s| !s.is_empty())
            .map(String::from);
        let org_id = claims
            .extra
            .get("org_id")
            .and_then(|v| v.as_str())
            .map(String::from);
        let org_ids = extract_string_array(&claims.extra, "org_ids");
        let groups = extract_string_array(&claims.extra, "groups");
        let mut permissions = extract_string_array(&claims.extra, "permissions");
        if permissions.is_empty() {
            permissions = extract_string_array(&claims.extra, "scopes");
        }
        if permissions.is_empty()
            && let Some(scope_str) = claims.extra.get("scope").and_then(|v| v.as_str())
        {
            permissions = scope_str.split_whitespace().map(String::from).collect();
        }

        let impersonated_by = match claims.extra.get("impersonated_by") {
            None => None,
            Some(val) => match val.as_str() {
                Some(s) if !s.is_empty() => Some(s.to_owned()),
                _ => {
                    tracing::warn!("malformed JWT impersonated_by claim; failing closed to None");
                    None
                }
            },
        };
        let act = match claims.extra.get("act") {
            None => None,
            Some(val) => match val
                .as_object()
                .and_then(|o| o.get("sub"))
                .and_then(|v| v.as_str())
            {
                Some(s) if !s.is_empty() => Some(s.to_owned()),
                _ => {
                    tracing::warn!("malformed JWT act claim; failing closed to None");
                    None
                }
            },
        };
        let mut jwt_claims_map = claims.extra.clone();
        jwt_claims_map.insert(
            "sub".to_owned(),
            serde_json::Value::String(claims.sub.clone()),
        );
        jwt_claims_map.insert(
            "iss".to_owned(),
            serde_json::Value::String(claims.iss.clone()),
        );
        jwt_claims_map.insert("tenant_id".to_owned(), serde_json::json!(claims.tenant_id));
        jwt_claims_map.insert("user_id".to_owned(), serde_json::json!(claims.user_id));
        if let Some(jti) = &claims.jti {
            jwt_claims_map.insert("jti".to_owned(), serde_json::Value::String(jti.clone()));
        }
        if let Some(sid) = &claims.sid {
            jwt_claims_map.insert("sid".to_owned(), serde_json::Value::String(sid.clone()));
        }
        jwt_claims_map.insert("roles".to_owned(), serde_json::json!(claims.roles));
        jwt_claims_map.insert("aud".to_owned(), serde_json::json!(claims.aud));
        let jwt_claims = Some(Arc::new(jwt_claims_map));

        let status = match claims.extra.get("status") {
            None => AuthStatus::Active,
            Some(val) => match val.as_str() {
                Some(s) => AuthStatus::from_claim_str(s),
                None => {
                    tracing::warn!("non-string JWT status claim; failing closed to suspended");
                    AuthStatus::Suspended
                }
            },
        };

        // Every claim value is kept, whatever its JSON type. A claim silently
        // dropped for a non-string value is indistinguishable from one the
        // provider never sent, so an RLS policy keyed on it would fail open
        // with no diagnostic — a numeric `seats` or boolean `beta` claim must
        // reach `$auth.metadata.*` typed, not be dropped or coerced to text.
        let mut metadata: HashMap<String, Value> = claims
            .extra
            .get("metadata")
            .and_then(|v| v.as_object())
            .map(|obj| {
                obj.iter()
                    .map(|(k, v)| (k.clone(), json_to_value(v.clone())))
                    .collect()
            })
            .unwrap_or_default();

        // Parse scope_expires claim: { "pro:all": 1735689600, "basic": 0 }
        if let Some(scope_expires) = claims
            .extra
            .get("scope_expires")
            .and_then(|v| v.as_object())
        {
            for (scope_name, ts) in scope_expires {
                if let Some(ts_val) = ts.as_u64() {
                    metadata.insert(
                        format!("scope_expires_at.{scope_name}"),
                        Value::Integer(ts_val as i64),
                    );
                }
            }
        }

        Self {
            id: if identity.user_id == 0 {
                claims.sub.clone()
            } else {
                identity.user_id.to_string()
            },
            username: identity.username.clone(),
            email,
            tenant_id: identity.tenant_id,
            tenant_key,
            org_id,
            org_ids,
            is_superuser: identity.is_superuser(),
            roles: identity.roles.iter().map(ToString::to_string).collect(),
            groups,
            permissions,
            impersonated_by,
            act,
            jwt_claims,
            status,
            metadata,
            auth_method: identity.auth_method.clone(),
            auth_time: if claims.iat > 0 {
                Some(claims.iat)
            } else {
                None
            },
            session_id,
            on_deny_override: None,
            database_id: None,
            risk_score: None,
        }
    }

    /// Build `AuthContext` from an already-verified JWT and its bound identity.
    ///
    /// JWT claims retain non-authoritative session detail such as organization,
    /// group, permission, and metadata fields. Identity fields that control
    /// authorization are taken from the verified identity, whose tenant and
    /// roles may be provider-bound rather than token-claim-derived.
    pub(crate) fn from_verified_jwt(
        verified_claims: &VerifiedJwtClaims,
        identity: &AuthenticatedIdentity,
        session_id: String,
    ) -> Self {
        Self::from_verified_claims(verified_claims.claims(), identity, session_id)
    }

    /// Build `AuthContext` from a DB-authenticated identity (SCRAM, password, API key).
    ///
    /// This is the fallback path when no JWT is presented. The context is
    /// populated from the `AuthenticatedIdentity` and credential store data.
    /// Extended fields (email, groups, org) are empty — they require JWT or
    /// JIT-provisioned `_system.auth_users` records.
    pub fn from_identity(identity: &AuthenticatedIdentity, session_id: String) -> Self {
        Self {
            id: identity.user_id.to_string(),
            username: identity.username.clone(),
            email: None,
            tenant_id: identity.tenant_id,
            tenant_key: None,
            org_id: None,
            org_ids: Vec::new(),
            is_superuser: identity.is_superuser(),
            roles: identity.roles.iter().map(|r| r.to_string()).collect(),
            groups: Vec::new(),
            permissions: Vec::new(),
            impersonated_by: None,
            act: None,
            jwt_claims: None,
            status: AuthStatus::Active,
            metadata: HashMap::new(),
            auth_method: identity.auth_method.clone(),
            auth_time: None,
            session_id,
            on_deny_override: None,
            database_id: None,
            risk_score: None,
        }
    }

    /// Check if the account status allows the request to proceed.
    ///
    /// Returns `Ok(())` for active accounts, `Err` with reason for blocked.
    pub fn check_status(&self) -> crate::Result<()> {
        match self.status {
            AuthStatus::Active | AuthStatus::Restricted | AuthStatus::ReadOnly => Ok(()),
            AuthStatus::Suspended => Err(crate::Error::RejectedAuthz {
                tenant_id: self.tenant_id,
                resource: "account suspended".into(),
            }),
            AuthStatus::Banned => Err(crate::Error::RejectedAuthz {
                tenant_id: self.tenant_id,
                resource: "account banned".into(),
            }),
            AuthStatus::PendingVerification => Err(crate::Error::RejectedAuthz {
                tenant_id: self.tenant_id,
                resource: "account pending verification".into(),
            }),
            AuthStatus::PendingDeletion => Err(crate::Error::RejectedAuthz {
                tenant_id: self.tenant_id,
                resource: "account pending deletion".into(),
            }),
            AuthStatus::Deactivated => Err(crate::Error::RejectedAuthz {
                tenant_id: self.tenant_id,
                resource: "account deactivated".into(),
            }),
        }
    }

    /// Check if the account allows write operations.
    pub fn allows_write(&self) -> bool {
        self.status.allows_write()
    }

    /// Check if the account status allows write operations, returning a typed denial otherwise.
    pub fn check_write(&self) -> crate::Result<()> {
        self.check_status()?;
        if !self.status.allows_write() {
            return Err(crate::Error::RejectedAuthz {
                tenant_id: self.tenant_id,
                resource: format!("account {} does not allow write operations", self.status),
            });
        }
        Ok(())
    }

    /// Scope names / grants carried on this context (`metadata["scopes"]` + `permissions`).
    pub fn restricted_scope_entries(&self) -> Vec<&str> {
        let mut entries = Vec::new();
        if let Some(Value::String(raw)) = self.metadata.get("scopes") {
            for item in raw.split(',') {
                let trimmed = item.trim();
                if !trimmed.is_empty() {
                    entries.push(trimmed);
                }
            }
        }
        for perm in &self.permissions {
            let trimmed = perm.trim();
            if !trimmed.is_empty() && !entries.contains(&trimmed) {
                entries.push(trimmed);
            }
        }
        entries
    }

    /// Resolve a `$auth.<field>` reference to its concrete value.
    ///
    /// Returns `None` if the field doesn't exist or is empty (deny by default).
    pub fn resolve_variable(&self, field: &str) -> Option<serde_json::Value> {
        match field {
            "id" | "sub" => Some(serde_json::Value::String(self.id.clone())),
            "username" => Some(serde_json::Value::String(self.username.clone())),
            "email" => self
                .email
                .as_ref()
                .map(|e| serde_json::Value::String(e.clone())),
            "tenant_id" => Some(serde_json::json!(self.tenant_id.as_u64())),
            "tenant_key" => self
                .tenant_key
                .as_ref()
                .filter(|k| !k.is_empty())
                .map(|k| serde_json::Value::String(k.clone())),
            "org_id" => self
                .org_id
                .as_ref()
                .map(|o| serde_json::Value::String(o.clone())),
            "org_ids" => Some(serde_json::Value::Array(
                self.org_ids
                    .iter()
                    .map(|s| serde_json::Value::String(s.clone()))
                    .collect(),
            )),
            "roles" => Some(serde_json::Value::Array(
                self.roles
                    .iter()
                    .map(|s| serde_json::Value::String(s.clone()))
                    .collect(),
            )),
            "groups" => Some(serde_json::Value::Array(
                self.groups
                    .iter()
                    .map(|s| serde_json::Value::String(s.clone()))
                    .collect(),
            )),
            "permissions" | "scopes" => Some(serde_json::Value::Array(
                self.permissions
                    .iter()
                    .map(|s| serde_json::Value::String(s.clone()))
                    .collect(),
            )),
            "impersonated_by" => self
                .impersonated_by
                .as_ref()
                .filter(|s| !s.is_empty())
                .map(|s| serde_json::Value::String(s.clone())),
            "act" => self
                .act
                .as_ref()
                .filter(|s| !s.is_empty())
                .map(|s| serde_json::Value::String(s.clone())),
            "status" => Some(serde_json::Value::String(self.status.to_string())),
            "auth_method" => Some(serde_json::Value::String(format!("{:?}", self.auth_method))),
            "auth_time" => self.auth_time.map(|t| serde_json::json!(t)),
            "session_id" => Some(serde_json::Value::String(self.session_id.clone())),
            "database_id" => self.database_id.map(|d| serde_json::json!(d.as_u64())),
            // An unassessed request resolves to `None`, exactly like
            // `database_id` above: predicates that gate on risk deny rather
            // than reading a fabricated zero score as "no risk".
            "risk_score" => self.risk_score.map(|s| serde_json::json!(s)),
            // Metadata sub-fields: $auth.metadata.<key>
            //
            // Converts via `Value`'s own `From` impl rather than a hand-rolled
            // match: `Value` is `#[non_exhaustive]`, so a local match would
            // need a wildcard arm that silently drops future variants. Using
            // the shared impl also keeps a numeric/boolean claim numeric or
            // boolean here instead of re-flattening it to a JSON string,
            // which would re-introduce the exact typing loss this type fixes.
            other if other.starts_with("metadata.") => {
                let key = &other["metadata.".len()..];
                self.metadata
                    .get(key)
                    .map(|v| serde_json::Value::from(v.clone()))
            }
            _ => None,
        }
    }

    /// Whether this context represents a superuser.
    pub fn is_superuser(&self) -> bool {
        self.is_superuser
    }

    /// Whether `metadata[key]` is an affirmative boolean flag.
    ///
    /// Accepts both `Value::Bool(true)` — what a provider issuing a proper
    /// JSON boolean claim produces — and the legacy `Value::String("true")`
    /// that every existing deployment still sends from a claim parser that
    /// coerces every metadata value to a string. Accepting only one
    /// of the two forms would break either new correctly-typed providers or
    /// every deployment already in the field. An absent key, or any other
    /// value (including `Value::Bool(false)` / `Value::String("false")`), is
    /// not affirmative — flags fail closed rather than defaulting to set.
    pub fn metadata_flag(&self, key: &str) -> bool {
        match self.metadata.get(key) {
            Some(Value::Bool(b)) => *b,
            Some(Value::String(s)) => s == "true",
            _ => false,
        }
    }
}

/// Extract a string array from a JSON object by key.
fn extract_string_array(obj: &HashMap<String, serde_json::Value>, key: &str) -> Vec<String> {
    obj.get(key)
        .and_then(|v| v.as_array())
        .map(|arr| {
            arr.iter()
                .filter_map(|v| v.as_str().map(String::from))
                .collect()
        })
        .unwrap_or_default()
}

/// Generate a cryptographically random session ID (`s_<128-bit hex>`).
///
/// Used as `$auth.session_id` in RLS predicates and as the audit
/// correlation key — must be unguessable.
pub fn generate_session_id() -> crate::Result<String> {
    super::random::generate_tagged_random_hex("s_")
}

#[cfg(test)]
#[path = "auth_context_tests.rs"]
mod tests;
