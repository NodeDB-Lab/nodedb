// SPDX-License-Identifier: BUSL-1.1

//! `[emergency]`: how `EMERGENCY LOCKDOWN` starts and how a lockdown ends
//! without a normal superuser login.
//!
//! ```toml
//! [emergency]
//! # What `EMERGENCY LOCKDOWN` does when the statement names no mode.
//! lockdown_default_mode = "persist"            # or "transient"
//! # 32 bytes or more, mode 0600. Empty keeps the break-glass route off.
//! #   head -c 48 /dev/urandom | base64 > /etc/nodedb/break-glass.key
//! break_glass_key_file = "/etc/nodedb/break-glass.key"
//! # Only these peers can reach the route. Any other peer gets 404.
//! break_glass_allow_from = ["127.0.0.1/32", "::1/128"]
//! # Wrong keys from one peer inside 15 minutes before a 15 minute refusal.
//! break_glass_max_failures = 5
//! # Operations that need a second superuser.
//! two_party_require_for = ["EMERGENCY LOCKDOWN", "IMPERSONATE", "DROP TENANT"]
//! ```

use serde::{Deserialize, Serialize};

use crate::control::security::net::cidr::Cidr;

/// The shortest break-glass key the server accepts, in bytes.
pub const MIN_BREAK_GLASS_KEY_BYTES: usize = 32;

/// The mode `EMERGENCY LOCKDOWN` takes when the statement names none.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum LockdownDefaultMode {
    /// Stored in the catalog, on every node, across restarts.
    #[default]
    Persist,
    /// Held in the memory of one node.
    Transient,
}

/// The `[emergency]` section.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EmergencySettings {
    /// The mode of a statement with no `PERSIST` or `TRANSIENT`.
    #[serde(default)]
    pub lockdown_default_mode: LockdownDefaultMode,
    /// Path of the break-glass key file. Empty keeps the route off.
    #[serde(default)]
    pub break_glass_key_file: String,
    /// Peers that can reach the break-glass route.
    #[serde(default = "default_break_glass_allow_from")]
    pub break_glass_allow_from: Vec<String>,
    /// Wrong keys from one peer before it is refused for 15 minutes.
    #[serde(default = "default_break_glass_max_failures")]
    pub break_glass_max_failures: u32,
    /// Operations that need two superusers.
    #[serde(default = "default_two_party_require_for")]
    pub two_party_require_for: Vec<String>,
}

fn default_break_glass_allow_from() -> Vec<String> {
    vec!["127.0.0.1/32".into(), "::1/128".into()]
}

fn default_break_glass_max_failures() -> u32 {
    5
}

fn default_two_party_require_for() -> Vec<String> {
    vec![
        "EMERGENCY LOCKDOWN".into(),
        "IMPERSONATE".into(),
        "DROP TENANT".into(),
    ]
}

impl Default for EmergencySettings {
    fn default() -> Self {
        Self {
            lockdown_default_mode: LockdownDefaultMode::default(),
            break_glass_key_file: String::new(),
            break_glass_allow_from: default_break_glass_allow_from(),
            break_glass_max_failures: default_break_glass_max_failures(),
            two_party_require_for: default_two_party_require_for(),
        }
    }
}

impl EmergencySettings {
    /// Refuse a section that cannot work. Runs at config load, so a bad key
    /// file stops the start instead of failing during an incident.
    pub fn validate(&self) -> crate::Result<()> {
        if self.break_glass_max_failures == 0 {
            return Err(config_error(
                "`[emergency] break_glass_max_failures` is 0. Set it to 1 or more.",
            ));
        }
        for entry in &self.break_glass_allow_from {
            if Cidr::parse(entry).is_none() {
                return Err(config_error(format!(
                    "`[emergency] break_glass_allow_from` entry '{entry}' is not an address or CIDR block. Use a form such as '10.0.0.0/8' or '::1/128'."
                )));
            }
        }
        if self.break_glass_key_file.is_empty() {
            return Ok(());
        }
        let key = std::fs::read_to_string(&self.break_glass_key_file).map_err(|e| {
            config_error(format!(
                "`[emergency] break_glass_key_file` '{}' is not readable: {e}. Create the file or empty the setting.",
                self.break_glass_key_file
            ))
        })?;
        if key.trim().len() < MIN_BREAK_GLASS_KEY_BYTES {
            return Err(config_error(format!(
                "`[emergency] break_glass_key_file` '{}' holds fewer than {MIN_BREAK_GLASS_KEY_BYTES} bytes. Write a longer key, for example `head -c 48 /dev/urandom | base64`.",
                self.break_glass_key_file
            )));
        }
        Ok(())
    }
}

fn config_error(detail: impl Into<String>) -> crate::Error {
    crate::Error::Config {
        detail: detail.into(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_default_section_is_valid_and_keeps_break_glass_off() {
        let settings = EmergencySettings::default();
        settings.validate().expect("valid");
        assert!(settings.break_glass_key_file.is_empty());
        assert_eq!(settings.lockdown_default_mode, LockdownDefaultMode::Persist);
    }

    #[test]
    fn a_short_key_file_is_refused() {
        let dir = tempfile::tempdir().expect("dir");
        let path = dir.path().join("key");
        std::fs::write(&path, "short").expect("write");
        let settings = EmergencySettings {
            break_glass_key_file: path.display().to_string(),
            ..Default::default()
        };
        let error = settings.validate().expect_err("short key").to_string();
        assert!(error.contains("fewer than 32 bytes"), "{error}");
    }

    #[test]
    fn a_long_key_file_is_accepted_and_a_missing_one_is_refused() {
        let dir = tempfile::tempdir().expect("dir");
        let path = dir.path().join("key");
        std::fs::write(&path, "k".repeat(48)).expect("write");
        let mut settings = EmergencySettings {
            break_glass_key_file: path.display().to_string(),
            ..Default::default()
        };
        settings.validate().expect("long key");
        settings.break_glass_key_file = dir.path().join("missing").display().to_string();
        assert!(settings.validate().is_err());
    }

    #[test]
    fn a_bad_peer_block_and_zero_failures_are_refused() {
        let settings = EmergencySettings {
            break_glass_allow_from: vec!["not-an-address".into()],
            ..Default::default()
        };
        assert!(settings.validate().is_err());
        let settings = EmergencySettings {
            break_glass_max_failures: 0,
            ..Default::default()
        };
        assert!(settings.validate().is_err());
    }

    #[test]
    fn the_section_parses_from_toml_and_rejects_an_unknown_key() {
        let parsed: EmergencySettings =
            toml::from_str("lockdown_default_mode = \"transient\"").expect("parse");
        assert_eq!(parsed.lockdown_default_mode, LockdownDefaultMode::Transient);
        assert!(toml::from_str::<EmergencySettings>("surprise = 1").is_err());
    }
}
