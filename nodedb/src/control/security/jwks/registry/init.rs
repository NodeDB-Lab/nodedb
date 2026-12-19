// SPDX-License-Identifier: BUSL-1.1

//! Registry construction: fetch JWKS from every configured provider on
//! startup (falling back to the disk cache), then spawn the periodic
//! refresh task.

use std::collections::HashMap;
use std::sync::Arc;

use crate::config::auth::JwtAuthConfig;
use crate::control::security::egress::{EgressPolicy, url_host_for_log};
use crate::control::security::jwks::cache::JwksCache;
use crate::control::security::jwks::fetch;
use crate::control::security::revocation::{
    RevocationIndexHandle, RevocationPoller, spawn_revocation_poll_loop,
};
use crate::control::security::sessions::SessionRegistry;

use super::cache_identity::static_cache_identity;
use super::state::JwksRegistry;
use super::targets::{RefreshTarget, RefreshTargets};
use super::verified::ProviderKey;

impl JwksRegistry {
    /// Create and initialize the registry.
    ///
    /// Fetches JWKS from all providers on startup and loads disk cache as fallback.
    /// [`Self::spawn_refresh_loop`] starts the periodic refresh.
    /// Every fetch goes through `policy`, the server's `[egress]` policy.
    pub async fn init(config: JwtAuthConfig, policy: Arc<EgressPolicy>) -> crate::Result<Self> {
        // Registry construction is also a public entry point, so it must not
        // rely on the server-config loader to reject unsafe static providers.
        // Validate before creating cache state, fetching remote keys, or
        // spawning a refresh task.
        config.validate(&policy)?;
        let cache = Arc::new(JwksCache::new(config.jwks_cache_path.clone()));

        // Load disk cache first (offline fallback).
        cache.load_from_disk();

        // Fetch from all providers (best-effort — failures use disk cache).
        for provider in &config.providers {
            let cache_identity = static_cache_identity(&provider.name);
            fetch::fetch_and_cache(
                &cache_identity,
                &provider.name,
                &provider.jwks_url,
                &cache,
                &policy,
            )
            .await;
        }

        let statics = config
            .providers
            .iter()
            .map(|p| RefreshTarget {
                cache_identity: static_cache_identity(&p.name),
                provider_name: p.name.clone(),
                jwks_url: p.jwks_url.clone(),
            })
            .collect();
        let targets = Arc::new(parking_lot::RwLock::new(RefreshTargets::with_statics(
            statics,
        )));

        let mut revocations = HashMap::new();
        let mut revocation_pollers = Vec::new();
        for provider in &config.providers {
            if let Some(revocation_url) = &provider.revocation_url {
                let index = RevocationIndexHandle::with_stale_threshold(
                    provider.revocation_poll_secs,
                    provider.revocation_fail_closed,
                    config.revocation_stale_threshold_secs,
                );
                let mut poller = RevocationPoller::new(
                    provider.name.clone(),
                    revocation_url.clone(),
                    provider.revocation_poll_secs,
                    index.clone(),
                    Arc::clone(&policy),
                )
                .map_err(|err| crate::Error::Config {
                    detail: format!(
                        "auth.jwt provider '{}' revocation client init failed: {err}",
                        provider.name
                    ),
                })?;
                if let Err(err) = poller.poll_once(None).await {
                    tracing::warn!(
                        provider = %provider.name,
                        host = %url_host_for_log(revocation_url),
                        error = err.category(),
                        "initial revocation feed poll failed"
                    );
                }
                revocations.insert(ProviderKey::Static(provider.name.clone()), index);
                revocation_pollers.push(poller);
            }
        }

        Ok(Self {
            providers: config.providers.clone(),
            cache,
            config,
            policy,
            targets,
            revocations: parking_lot::RwLock::new(revocations),
            revocation_pollers: parking_lot::Mutex::new(revocation_pollers),
            catalog_revocation_stops: parking_lot::Mutex::new(HashMap::new()),
            session_registry: parking_lot::RwLock::new(None),
        })
    }

    /// Attach the shared [`SessionRegistry`] used by runtime-spawned catalog
    /// revocation pollers to kill active sessions when a token is revoked.
    pub fn set_session_registry(&self, session_registry: Arc<SessionRegistry>) {
        *self.session_registry.write() = Some(session_registry);
    }

    /// Start the periodic key refresh, joined at the Control Plane drain.
    ///
    /// It runs with no static provider too: a catalog provider registered
    /// later joins its targets.
    pub fn spawn_refresh_loop(
        &self,
        registry: &crate::control::shutdown::LoopRegistry,
        shutdown: &crate::control::shutdown::ShutdownWatch,
    ) {
        let targets = Arc::clone(&self.targets);
        let cache = Arc::clone(&self.cache);
        let policy = Arc::clone(&self.policy);
        let refresh_secs = self.config.jwks_refresh_secs;
        crate::control::shutdown::spawn_loop(
            registry,
            shutdown,
            "jwks_refresh",
            crate::control::shutdown::ShutdownPhase::DrainingControlPlane,
            move |shutdown| fetch::run_refresh_loop(targets, cache, refresh_secs, policy, shutdown),
        );
    }

    /// Start background revocation feed polling for each static provider that
    /// configured `revocation_url`.
    pub fn spawn_revocation_poll_loop(
        &self,
        session_registry: Arc<SessionRegistry>,
        registry: &crate::control::shutdown::LoopRegistry,
        shutdown: &crate::control::shutdown::ShutdownWatch,
    ) {
        self.set_session_registry(Arc::clone(&session_registry));
        let pollers = std::mem::take(&mut *self.revocation_pollers.lock());
        for poller in pollers {
            spawn_revocation_poll_loop(poller, Arc::clone(&session_registry), registry, shutdown);
        }
    }
}
