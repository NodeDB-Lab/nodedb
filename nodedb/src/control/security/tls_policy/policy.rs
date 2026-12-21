// SPDX-License-Identifier: BUSL-1.1

//! [`TlsPolicy`] — the parsed, comparison-ready form of `[auth.tls_policy]`,
//! and the decision it makes about one connection.
//!
//! The policy holds a [`TlsVersion`], never the operator's string: parsing
//! happens once, at load, so an unparseable minimum fails startup instead of
//! reaching a comparison that cannot be made correctly.

use super::config::TlsPolicyConfig;
use super::transport::TransportSecurity;
use super::version::TlsVersion;

/// Why a connection was refused on transport grounds.
///
/// Carries no tenant or identity: the guard that raises it owns that context
/// and wraps this into the transport-neutral authorization rejection.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum TlsRefusal {
    /// The connection carries no TLS and the policy rejects cleartext.
    #[error("cleartext connections rejected by TLS policy")]
    CleartextRejected,
    /// TLS was negotiated below the configured minimum.
    #[error("TLS {negotiated} is below the required minimum TLS {required}")]
    VersionBelowMinimum {
        negotiated: TlsVersion,
        required: TlsVersion,
    },
    /// TLS was negotiated but its version could not be identified, so it
    /// cannot be shown to clear the minimum.
    #[error("negotiated TLS version could not be identified")]
    UnidentifiedVersion,
}

/// TLS enforcement policy for accepted connections.
///
/// Constructed once from [`TlsPolicyConfig`] at startup and read per
/// connection; it holds no mutable state and no per-connection memory, so a
/// long-lived server accumulates nothing here.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TlsPolicy {
    enabled: bool,
    min_version: TlsVersion,
    reject_cleartext: bool,
}

impl Default for TlsPolicy {
    /// Enforcement off, matching [`TlsPolicyConfig::default`].
    fn default() -> Self {
        Self {
            enabled: false,
            min_version: TlsVersion::Tls1_2,
            reject_cleartext: false,
        }
    }
}

impl TlsPolicy {
    /// Build the policy from the operator's configuration.
    ///
    /// Returns [`crate::Error::Config`] when `min_tls_version` is not a TLS
    /// version. The value is parsed even when `enabled` is false: a typo in a
    /// dormant section must not lie in wait until the day enforcement is
    /// switched on.
    pub fn from_config(config: &TlsPolicyConfig) -> crate::Result<Self> {
        Ok(Self {
            enabled: config.enabled,
            min_version: TlsVersion::parse(&config.min_tls_version)?,
            reject_cleartext: config.reject_cleartext,
        })
    }

    /// Whether this policy refuses anything at all.
    pub fn is_enforcing(&self) -> bool {
        self.enabled
    }

    /// The minimum version TLS connections must negotiate.
    pub fn min_version(&self) -> TlsVersion {
        self.min_version
    }

    /// Decide whether a connection may proceed.
    ///
    /// `transport` is what the connection actually negotiated, captured at
    /// accept. `is_superuser` comes from the authenticated identity, which is
    /// why this runs after authentication rather than at accept.
    ///
    /// The superuser carve-out is deliberately narrow: it exempts a superuser
    /// from the **cleartext** rejection only, so an operator who has just
    /// turned `reject_cleartext` on still has a local administrative way in.
    /// It does **not** exempt anyone from the minimum-version check — a
    /// superuser session on an obsolete TLS version is the most valuable
    /// session on the server to downgrade, so the carve-out that would let it
    /// happen does not exist.
    pub fn check_connection(
        &self,
        transport: TransportSecurity,
        is_superuser: bool,
    ) -> Result<(), TlsRefusal> {
        if !self.enabled {
            return Ok(());
        }

        match transport {
            TransportSecurity::Cleartext => {
                if self.reject_cleartext && !is_superuser {
                    return Err(TlsRefusal::CleartextRejected);
                }
                Ok(())
            }
            TransportSecurity::Tls(negotiated) => {
                if negotiated < self.min_version {
                    return Err(TlsRefusal::VersionBelowMinimum {
                        negotiated,
                        required: self.min_version,
                    });
                }
                Ok(())
            }
            TransportSecurity::TlsUnidentified => Err(TlsRefusal::UnidentifiedVersion),
        }
    }
}

#[cfg(test)]
#[path = "policy_tests.rs"]
mod tests;
