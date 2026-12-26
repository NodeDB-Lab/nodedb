// SPDX-License-Identifier: BUSL-1.1

//! Superuser password resolution and auto-generation.

use super::config::AuthConfig;
use super::config::AuthMode;

impl AuthConfig {
    /// Resolve the superuser password from env var, config, or persisted
    /// auto-generated file. Returns None in trust mode (no password needed).
    ///
    /// Resolution order:
    /// 1. `NODEDB_SUPERUSER_PASSWORD` env var
    /// 2. `auth.superuser_password` config field
    /// 3. Persisted file at `<data_dir>/.superuser_password` (auto-generated
    ///    on first run when neither of the above is set)
    pub fn resolve_superuser_password(
        &self,
        data_dir: &std::path::Path,
    ) -> crate::Result<Option<String>> {
        if self.mode == AuthMode::Trust {
            return Ok(None);
        }

        if let Ok(env_pw) = std::env::var("NODEDB_SUPERUSER_PASSWORD")
            && !env_pw.is_empty()
        {
            return Ok(Some(env_pw));
        }

        if let Some(ref pw) = self.superuser_password
            && !pw.is_empty()
        {
            return Ok(Some(pw.clone()));
        }

        // Auto-generate on first run, persist to data dir for subsequent runs.
        let pw_path = data_dir.join(".superuser_password");
        if let Ok(existing) = std::fs::read_to_string(&pw_path) {
            let trimmed = existing.trim().to_string();
            if !trimmed.is_empty() {
                return Ok(Some(trimmed));
            }
        }

        let generated = generate_superuser_password();
        if let Some(parent) = pw_path.parent() {
            std::fs::create_dir_all(parent).map_err(|e| crate::Error::Config {
                detail: format!("failed to create data dir {parent:?}: {e}"),
            })?;
        }
        crate::control::cluster::pem_io::replace_file(&pw_path, generated.as_bytes()).map_err(
            |e| crate::Error::Config {
                detail: format!("failed to persist superuser password to {pw_path:?}: {e}"),
            },
        )?;

        eprintln!();
        eprintln!("  ╔══════════════════════════════════════════════════════════════╗");
        eprintln!("  ║         AUTO-GENERATED SUPERUSER PASSWORD (FIRST RUN)        ║");
        eprintln!("  ╠══════════════════════════════════════════════════════════════╣");
        eprintln!("  ║  user:     {:<50}║", self.superuser_name);
        eprintln!("  ║  saved to: {:<50}║", pw_path.display().to_string());
        eprintln!("  ║                                                              ║");
        eprintln!("  ║  The password is written to that file with mode 0600 and is  ║");
        eprintln!("  ║  never printed: process output reaches container logs, shell ║");
        eprintln!("  ║  scrollback, and log shippers that no longer protect it.     ║");
        eprintln!("  ║  Read it once, store it in your secret manager, delete it.   ║");
        eprintln!("  ║  Override via NODEDB_SUPERUSER_PASSWORD or auth config.      ║");
        eprintln!("  ╚══════════════════════════════════════════════════════════════╝");
        eprintln!();

        Ok(Some(generated))
    }
}

fn generate_superuser_password() -> String {
    use rand::RngExt;
    const ALPHABET: &[u8] = b"abcdefghijkmnopqrstuvwxyzABCDEFGHJKLMNPQRSTUVWXYZ23456789";
    let mut rng = rand::rng();
    (0..24)
        .map(|_| ALPHABET[rng.random_range(0..ALPHABET.len())] as char)
        .collect()
}
