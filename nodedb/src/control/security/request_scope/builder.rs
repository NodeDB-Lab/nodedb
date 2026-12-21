// SPDX-License-Identifier: BUSL-1.1

//! [`RequestAuthScopeBuilder`] — infallible construction of a
//! [`RequestAuthScope`](super::RequestAuthScope).

use nodedb_types::DatabaseId;

use crate::control::security::auth_context::{AuthContext, generate_session_id};
use crate::control::security::deny::DenyMode;
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::security::jwks::registry::VerifiedJwtClaims;
use crate::control::security::risk::client_ip_from_peer;
use crate::control::security::scope::enrichment::enrich_auth_context_with_scopes;

use super::client_scope::ClientRequestScope;
use super::resolved::RequestAuthScope;
use super::stores::AuthStores;

/// Builder for [`RequestAuthScope`].
///
/// `stores` is a required constructor argument, not an optional builder
/// method. Making enrichment opt-in would let a transport silently skip
/// [`enrich_auth_context_with_scopes`]: without it, `$auth.metadata` never
/// carries `scope_status.<name>` / `quota_remaining.<name>` /
/// `quota_pct.<name>`, so `$auth.scope_status()` / `$auth.quota_remaining()`
/// / `$auth.quota_pct()` resolve to `None` in RLS predicates — which is
/// indistinguishable from "this user has no such scope/quota" and fails
/// closed (denies access) rather than erroring loudly. Requiring the stores
/// at construction makes that skip impossible to write by accident.
pub struct RequestAuthScopeBuilder<'a> {
    identity: &'a AuthenticatedIdentity,
    stores: AuthStores<'a>,
    session_database: Option<DatabaseId>,
    on_deny: Option<DenyMode>,
    verified_jwt: Option<&'a VerifiedJwtClaims>,
    session_id: Option<String>,
    adopted_auth_context: Option<AuthContext>,
    client_ip: Option<String>,
}

impl<'a> RequestAuthScopeBuilder<'a> {
    /// Only [`RequestAuthScope::builder`](super::RequestAuthScope::builder)
    /// constructs a builder — callers reach this type through that entry
    /// point so the required `stores` argument can never be omitted.
    pub(super) fn new(identity: &'a AuthenticatedIdentity, stores: AuthStores<'a>) -> Self {
        Self {
            identity,
            stores,
            session_database: None,
            on_deny: None,
            verified_jwt: None,
            session_id: None,
            adopted_auth_context: None,
            client_ip: None,
        }
    }

    /// The session's currently active database (from `USE DATABASE` or a
    /// prior session bind). Takes precedence over `identity.default_database`
    /// when resolving the scope's database.
    pub fn with_session_database(mut self, db: Option<DatabaseId>) -> Self {
        self.session_database = db;
        self
    }

    /// A denial-behavior override (e.g. from `SET LOCAL nodedb.on_deny` or a
    /// per-query `ON DENY` clause).
    pub fn with_on_deny(mut self, mode: Option<DenyMode>) -> Self {
        self.on_deny = mode;
        self
    }

    /// An already-verified JWT to build the `AuthContext` from. When absent,
    /// the context is built from `identity` alone via
    /// [`AuthContext::from_identity`].
    pub fn with_verified_jwt(mut self, claims: &'a VerifiedJwtClaims) -> Self {
        self.verified_jwt = Some(claims);
        self
    }

    /// Same as [`Self::with_verified_jwt`], but accepts the `Option` a caller
    /// typically has in hand (e.g. from
    /// [`resolve_auth_parts`](crate::control::server::http::auth::resolve_auth_parts))
    /// instead of requiring an `if let Some(..) = ..` reassignment at every
    /// call site.
    pub fn with_optional_verified_jwt(mut self, claims: Option<&'a VerifiedJwtClaims>) -> Self {
        self.verified_jwt = claims;
        self
    }

    /// The opaque session identifier to stamp on the resulting context.
    /// Defaults to a freshly generated one via `generate_session_id()`.
    pub fn with_session_id(mut self, session_id: impl Into<String>) -> Self {
        self.session_id = Some(session_id.into());
        self
    }

    /// Adopt an already-built `AuthContext` instead of constructing one from
    /// `identity` (or a verified JWT) inside [`Self::build`].
    ///
    /// The one sanctioned caller is pgwire's pooled opaque session-handle
    /// path (`SET LOCAL nodedb.auth_session = '<handle>'`):
    /// `SessionHandleStore::resolve` hands back a whole cached `AuthContext`
    /// from a prior authentication, not the raw identity/JWT ingredients
    /// [`Self::build`] normally starts from. Discarding that cached context
    /// and rebuilding one from `identity` would silently drop whatever the
    /// pooled request's context carried (email, org membership, groups,
    /// metadata, ...) and answer `$auth.*` for the wrong principal.
    ///
    /// Note the scope's `identity` remains the *connection's* authenticated
    /// identity while the adopted context describes the *pooled request's*
    /// principal. That split is deliberate: the connection identity governs
    /// RBAC and tenant scoping, the adopted context governs `$auth.*`
    /// substitution and audit attribution.
    ///
    /// Adopting it keeps that identity intact while still routing it through
    /// the exact same [`Self::build`] tail every other construction path
    /// gets: database stamping (so `database_id` and `auth.database_id`
    /// still cannot drift apart, even on this path) and scope-grant
    /// enrichment (so a pooled session's `$auth.scope_status(...)` resolves
    /// instead of fail-closed-denying, which it did before this existed —
    /// a cached context is enriched only at the moment it is created, never
    /// again while pooled).
    pub fn with_adopted_auth_context(mut self, ctx: AuthContext) -> Self {
        self.adopted_auth_context = Some(ctx);
        self
    }

    /// Resolve the scope. Fails only when the OS random source fails while
    /// generating a session id. Database precedence resolution cannot fail,
    /// and JWT verification already happened upstream of this builder
    /// (see [`Self::with_verified_jwt`]).
    ///
    /// Order of operations:
    /// 1. Resolve the database once: session database -> identity's default
    ///    database -> [`DatabaseId::DEFAULT`].
    /// 2. Take the adopted `AuthContext` if [`Self::with_adopted_auth_context`]
    ///    supplied one; else build it from the verified JWT if supplied, else
    ///    from `identity` alone.
    /// 3. Stamp `auth.database_id` with the resolved database.
    /// 4. Apply the `on_deny` override, if any.
    /// 5. Enrich `auth` with scope-grant and quota status via
    ///    [`enrich_auth_context_with_scopes`] — the entire reason `stores` is
    ///    a required argument. This step runs even for an adopted context,
    ///    since a pooled `AuthContext` was enriched only once, at
    ///    handle-creation time, and may be stale. It is also where a
    ///    conditional grant's `WHEN` / `REQUIRE` clauses are evaluated: this
    ///    builder is the single place a grant meets the request it might
    ///    apply to, holding both the `AuthContext` and the client address
    ///    those conditions need, so a grant whose conditions fail is dropped
    ///    here and contributes no scope.
    /// 6. Stamp `auth.risk_score` when risk scoring is enabled, the identity
    ///    is not an internal service, and [`Self::build_for_client`] supplied
    ///    a usable client address. Enforcement of the resulting decision lives
    ///    at the request-admission gate, not here.
    pub fn build(self) -> crate::Result<RequestAuthScope<'a>> {
        let resolved_db = self
            .session_database
            .or(self.identity.default_database)
            .unwrap_or(DatabaseId::DEFAULT);

        let mut auth = match self.adopted_auth_context {
            Some(adopted) => adopted,
            None => {
                let session_id = match self.session_id {
                    Some(id) => id,
                    None => generate_session_id()?,
                };
                match self.verified_jwt {
                    Some(claims) => {
                        AuthContext::from_verified_jwt(claims, self.identity, session_id)
                    }
                    None => AuthContext::from_identity(self.identity, session_id),
                }
            }
        };

        auth.database_id = Some(resolved_db);

        if let Some(mode) = self.on_deny {
            auth.on_deny_override = Some(mode);
        }

        // `enrich_auth_context_with_scopes` reads `org_ids` while also
        // taking `auth` mutably; clone the (small) org list up front rather
        // than restructuring the helper's signature.
        let org_ids = auth.org_ids.clone();
        enrich_auth_context_with_scopes(
            &mut auth,
            self.stores.scope_grants,
            self.stores.quota_manager,
            &org_ids,
            self.client_ip.as_deref(),
            crate::control::security::time::now_secs(),
        );

        // Risk scoring. Internal-service identities (triggers, Raft apply,
        // CRDT sync, scheduler, replay) are exempt here for the same reason
        // the request-admission gate exempts them from the blacklist and
        // rate-limit guards: server-owned work must never be scored or
        // refused, and scoring it would also pollute the known-IP cache with
        // loopback traffic.
        if self.stores.risk_scorer.is_enabled()
            && !self.identity.is_internal_service()
            && let Some(client_ip) = self.client_ip.as_deref()
        {
            let (score, _decision, _signals) =
                self.stores.risk_scorer.score(&auth.id, client_ip, &auth);
            auth.risk_score = Some(score);
        }

        Ok(RequestAuthScope::new(self.identity, auth, resolved_db))
    }

    /// Resolve the scope against the transport's real peer address and keep
    /// the two bound together as a [`ClientRequestScope`].
    ///
    /// This is the only way a client address enters a scope, and the only way
    /// to produce the value the request-admission gate accepts. Both facts are
    /// deliberate: before this existed, the address was an optional builder
    /// method *and* a separate argument to the gate, so a transport could pass
    /// the gate a real address while its scope carried none — leaving
    /// `$auth.risk_score` unstamped (which the gate refuses as unassessed once
    /// risk scoring is enabled) and every `REQUIRE IP` grant silently
    /// withheld, with nothing at the call site to show for it.
    ///
    /// `peer_addr` must be the genuine remote address in whatever shape its
    /// socket layer produced (`10.1.2.3:5432`, `[::1]:5432`, or a bare
    /// address) — never a placeholder and never a transport label. Anything
    /// that does not parse as an address is discarded by
    /// [`client_ip_from_peer`], leaving the scope unassessed rather than
    /// mis-scoring every request behind that transport as if the placeholder
    /// were a real client.
    ///
    /// A scope that is never presented to an admission door — row-level
    /// security and redaction resolution inside the SQL execution tree — uses
    /// [`Self::build`] instead.
    pub fn build_for_client<'p>(
        mut self,
        peer_addr: &'p str,
    ) -> crate::Result<ClientRequestScope<'a, 'p>> {
        self.client_ip = client_ip_from_peer(peer_addr);
        Ok(ClientRequestScope::new(self.build()?, peer_addr))
    }
}

#[cfg(test)]
#[path = "builder_tests.rs"]
mod tests;
