// SPDX-License-Identifier: BUSL-1.1

//! The JWKS endpoints the periodic refresh task fetches: every static
//! provider of `[auth.jwt]`, and every catalog OIDC provider registered on
//! this node.

use std::collections::HashMap;

/// One JWKS endpoint and the cache identity its keys live under.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RefreshTarget {
    pub cache_identity: String,
    pub provider_name: String,
    pub jwks_url: String,
}

/// The endpoints the refresh task fetches each tick.
#[derive(Debug, Default)]
pub struct RefreshTargets {
    statics: Vec<RefreshTarget>,
    /// Catalog providers by name.
    catalog: HashMap<String, RefreshTarget>,
}

impl RefreshTargets {
    /// The static providers of `[auth.jwt]`.
    pub fn with_statics(statics: Vec<RefreshTarget>) -> Self {
        Self {
            statics,
            catalog: HashMap::new(),
        }
    }

    /// Register catalog provider `target`. Returns the target it replaced,
    /// whose cached keys the caller drops when its identity differs.
    pub fn put_catalog(&mut self, target: RefreshTarget) -> Option<RefreshTarget> {
        self.catalog.insert(target.provider_name.clone(), target)
    }

    /// Unregister catalog provider `name`. Returns its target.
    pub fn remove_catalog(&mut self, name: &str) -> Option<RefreshTarget> {
        self.catalog.remove(name)
    }

    /// Whether catalog provider `name` is registered.
    pub fn has_catalog(&self, name: &str) -> bool {
        self.catalog.contains_key(name)
    }

    /// The name of every registered catalog provider.
    pub fn catalog_names(&self) -> Vec<String> {
        self.catalog.keys().cloned().collect()
    }

    /// Every endpoint to fetch, static providers first.
    pub fn snapshot(&self) -> Vec<RefreshTarget> {
        self.statics
            .iter()
            .chain(self.catalog.values())
            .cloned()
            .collect()
    }
}

#[cfg(test)]
#[path = "targets_tests.rs"]
mod tests;
