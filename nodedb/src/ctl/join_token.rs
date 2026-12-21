// SPDX-License-Identifier: BUSL-1.1

//! `nodedb join-token --create` — thin CLI wrapper over
//! [`nodedb_cluster::auth::join_token`].
//!
//! The opaque token binds the target node, expiry, and cluster CA certificate
//! under HMAC-SHA256 keyed by the persisted `cluster_secret`. The joiner uses
//! the embedded CA to authenticate the bootstrap TLS listener before sending
//! the bearer token. Verification and issuance
//! logic live in `nodedb_cluster::auth::join_token` — the single
//! source of truth for the token format.
//!
//! Verification is consumed by the bootstrap-listener handler in
//! `nodedb/src/control/cluster/bootstrap_listener.rs` via
//! `nodedb_cluster::verify_token`.

use std::fs;
use std::path::Path;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use nodedb_cluster::auth::join_token as tok;

const CLUSTER_SECRET_LEN: usize = 32;

pub fn create(data_dir: &Path, for_node: u64, ttl: Duration) -> Result<(), String> {
    let tls_dir = data_dir.join("tls");
    let secret_path = tls_dir.join("cluster_secret.bin");
    let secret = read_cluster_secret(&secret_path)?;
    let ca_der = read_ca_cert(&tls_dir.join("ca.crt"))?;
    let issuer_cert = read_ca_cert(&tls_dir.join("node.crt"))?;
    let issuer_spki = nodedb_cluster::spki_pin_from_cert_der(&issuer_cert)
        .map_err(|e| format!("read bootstrap issuer SPKI: {e}"))?;

    let expiry = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|e| format!("system clock before UNIX epoch: {e}"))?
        + ttl;
    let expiry_secs = expiry.as_secs();

    let hex = tok::issue_token(&secret, for_node, expiry_secs, issuer_spki, &ca_der)
        .map_err(|e| format!("issue token: {e}"))?;

    println!("join token (expires at unix {expiry_secs}):");
    println!("{hex}");
    println!();
    println!("usage on joiner:");
    println!("  NODEDB_JOIN_TOKEN={hex} nodedb <config.toml>");
    Ok(())
}

fn read_ca_cert(path: &Path) -> Result<Vec<u8>, String> {
    let pem = fs::read(path).map_err(|e| format!("read cluster CA {}: {e}", path.display()))?;
    let mut reader = std::io::BufReader::new(pem.as_slice());
    let cert = rustls_pemfile::certs(&mut reader)
        .next()
        .ok_or_else(|| format!("cluster CA {} contains no certificate", path.display()))?
        .map_err(|e| format!("parse cluster CA {}: {e}", path.display()))?;
    Ok(cert.as_ref().to_vec())
}

fn read_cluster_secret(path: &Path) -> Result<[u8; CLUSTER_SECRET_LEN], String> {
    let bytes =
        fs::read(path).map_err(|e| format!("read cluster secret {}: {e}", path.display()))?;
    if bytes.len() != CLUSTER_SECRET_LEN {
        return Err(format!(
            "cluster secret {} has {} bytes, expected {CLUSTER_SECRET_LEN}",
            path.display(),
            bytes.len()
        ));
    }
    let mut out = [0u8; CLUSTER_SECRET_LEN];
    out.copy_from_slice(&bytes);
    Ok(out)
}

#[cfg(test)]
#[path = "join_token_tests.rs"]
mod tests;
