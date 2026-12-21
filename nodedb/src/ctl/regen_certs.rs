// SPDX-License-Identifier: BUSL-1.1

//! `nodedb regen-certs` — reissue the per-node certificate under the
//! existing CA.
//!
//! Loads `data_dir/tls/{ca.crt,ca.key}`, issues a fresh leaf bound to
//! SANs `node-<id>` + `"nodedb"`, and writes `node.crt` + `node.key`
//! (0600). The `cluster_secret.bin` is untouched so the envelope MAC
//! key stays stable across reissue. The CA itself is unchanged —
//! other nodes' trust store needs no update.
//!
//! Used after a node-cert compromise / near-expiry. For a CA
//! rotation, use `nodedb rotate-ca --stage` + `--finalize`.

use std::fs;
use std::io::BufReader;
use std::path::Path;

use nodedb_cluster::issue_leaf_for_sans;
use nodedb_cluster::transport::config::SNI_HOSTNAME;
use nodedb_cluster::transport::pki_types::CertificateDer;

use crate::control::cluster::pem_io;

pub fn run(data_dir: &Path, node_id: u64) -> Result<(), String> {
    let tls_dir = data_dir.join("tls");
    let ca_cert_path = tls_dir.join("ca.crt");
    let ca_key_path = tls_dir.join("ca.key");

    if !ca_cert_path.exists() {
        return Err(format!(
            "CA cert not found at {}. This node was not bootstrapped as a CA authority; \
             use `rotate-ca --stage` to introduce a new CA cluster-wide instead.",
            ca_cert_path.display()
        ));
    }
    if !ca_key_path.exists() {
        return Err(format!(
            "CA private key not found at {}. Either the bootstrap predates CA-key \
             persistence (upgrade path: `rotate-ca --stage` + `--finalize` to swap to \
             a fresh CA with a persisted key), or the key was deliberately removed \
             after bootstrap. Without it, a same-CA reissue is impossible.",
            ca_key_path.display()
        ));
    }

    ensure_ca_key_perms(&ca_key_path)?;

    let ca_cert_bytes = fs::read(&ca_cert_path)
        .map_err(|e| format!("read ca.crt {}: {e}", ca_cert_path.display()))?;
    let ca_cert_der = parse_single_cert_pem(&ca_cert_bytes)
        .map_err(|e| format!("parse ca.crt {}: {e}", ca_cert_path.display()))?;

    let ca_key_bytes = fs::read(&ca_key_path)
        .map_err(|e| format!("read ca.key {}: {e}", ca_key_path.display()))?;
    let ca_key_der = parse_private_key_pem(&ca_key_bytes)
        .map_err(|e| format!("parse ca.key {}: {e}", ca_key_path.display()))?;

    let ca = nexar::transport::tls::ClusterCa::from_der(&ca_key_der, &ca_cert_der)
        .map_err(|e| format!("reload CA: {e}"))?;

    let node_san = format!("node-{node_id}");
    let creds = issue_leaf_for_sans(&ca, &[&node_san, SNI_HOSTNAME])
        .map_err(|e| format!("issue new leaf: {e}"))?;

    // `write_pem_cert` / `write_pem_key` route through
    // `nodedb_wal::segment::atomic_write_fsync`: each writes to a sibling
    // `.tmp` file, fsyncs it, renames it over the destination, then fsyncs
    // the parent directory. No additional staging is needed.
    let node_cert_path = tls_dir.join("node.crt");
    let node_key_path = tls_dir.join("node.key");

    write_pem_cert(&tls_dir, "node.crt", creds.cert.as_ref())
        .map_err(|e| format!("write {}: {e}", node_cert_path.display()))?;
    write_pem_key(&tls_dir, "node.key", creds.key.secret_der())
        .map_err(|e| format!("write {}: {e}", node_key_path.display()))?;

    println!("reissued node cert:");
    println!("  node_id:   {node_id}");
    println!("  SANs:      [{node_san}, {SNI_HOSTNAME}]");
    println!("  cert:      {}", node_cert_path.display());
    println!("  key:       {} (0600)", node_key_path.display());
    println!();
    println!("restart the node to pick up the new cert. CA + cluster_secret unchanged;");
    println!("no action required on peer nodes.");
    Ok(())
}

fn parse_single_cert_pem(bytes: &[u8]) -> Result<CertificateDer<'static>, String> {
    let mut reader = BufReader::new(bytes);
    let mut iter = rustls_pemfile::certs(&mut reader);
    match iter.next() {
        Some(Ok(cert)) => Ok(cert),
        Some(Err(e)) => Err(format!("pem: {e}")),
        None => Err("no CERTIFICATE block".into()),
    }
}

fn parse_private_key_pem(bytes: &[u8]) -> Result<Vec<u8>, String> {
    let mut reader = BufReader::new(bytes);
    let key = rustls_pemfile::private_key(&mut reader)
        .map_err(|e| format!("pem: {e}"))?
        .ok_or_else(|| "no PRIVATE KEY block".to_string())?;
    Ok(key.secret_der().to_vec())
}

// PEM writers live in `crate::control::cluster::pem_io`. These thin aliases
// keep the call sites in this module short.
fn write_pem_cert(dir: &Path, name: &str, der: &[u8]) -> std::io::Result<()> {
    pem_io::write_pem_cert(dir, name, der)
}
fn write_pem_key(dir: &Path, name: &str, der: &[u8]) -> std::io::Result<()> {
    pem_io::write_pem_private_key(dir, name, der)
}

fn ensure_ca_key_perms(path: &Path) -> Result<(), String> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let meta = fs::metadata(path).map_err(|e| format!("stat {}: {e}", path.display()))?;
        let mode = meta.permissions().mode() & 0o777;
        if mode & 0o077 != 0 {
            return Err(format!(
                "CA key {} has mode {:04o}; refuse to use. chmod 600 {} and retry.",
                path.display(),
                mode,
                path.display()
            ));
        }
    }
    #[cfg(not(unix))]
    {
        let _ = path;
    }
    Ok(())
}

#[cfg(test)]
#[path = "regen_certs_tests.rs"]
mod tests;
