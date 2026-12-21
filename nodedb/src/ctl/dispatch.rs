// SPDX-License-Identifier: BUSL-1.1

//! Subcommand dispatch table.

use std::path::PathBuf;

use super::args::parse_flags;
use super::restore::{RestoreArgs, parse_restore_args};
use super::{healthcheck, join_token, regen_certs, restore, rotate_ca};

/// All operator subcommands. Constructed by [`parse_subcommand`] from
/// the raw `std::env::args()` tail so `main()` can decide before it
/// touches any config or tracing state.
#[derive(Debug, PartialEq)]
pub enum Subcommand {
    /// Reissue the per-node cert under the existing CA. Restart required.
    RegenCerts { data_dir: PathBuf, node_id: u64 },
    /// Stage a new CA: generate + register for cluster-wide trust.
    RotateCaStage { data_dir: PathBuf },
    /// Finalize a rotation: remove the named CA fingerprint from trust.
    RotateCaFinalize { remove_fingerprint: String },
    /// Issue a short-lived HMAC-signed token for a joining node.
    JoinTokenCreate {
        data_dir: PathBuf,
        for_node: u64,
        ttl: std::time::Duration,
    },
    /// Probe the local HTTP `/health` endpoint and exit 0/1.
    /// Used by container `HEALTHCHECK` directives so distroless /
    /// Chainguard runtime images don't need to ship `curl`.
    Healthcheck { port: u16 },
    /// Restore this node offline to a point in time: a base snapshot plus
    /// archived WAL cut at the target.
    Restore(RestoreArgs),
    /// Print the version string and exit 0.
    PrintVersion,
    /// Reserved subcommand that is not yet implemented.
    NotImplemented { name: String },
}

/// Stub subcommand descriptions for reserved names.
fn stub_description(name: &str) -> &'static str {
    match name {
        "migrate" => "schema/data migration",
        "backup" => "online backup",
        "verify" => "verify (consistency check)",
        "repair" => "repair",
        "dump" => "dump (logical export)",
        "fsck" => "fsck",
        _ => "not yet implemented",
    }
}

/// Parse `args` (the tail of `std::env::args()` after the binary name)
/// into a subcommand. Returns `Ok(None)` when the first arg doesn't
/// look like a subcommand (i.e. it's a config-file path and the
/// caller should fall through to the server bootstrap path).
pub fn parse_subcommand(args: &[String]) -> Result<Option<Subcommand>, String> {
    let Some(first) = args.first() else {
        return Ok(None);
    };
    // Anything that is not a subcommand name is a config file path, so the
    // `nodedb /etc/nodedb.toml` spelling keeps working.
    let name = first.as_str();
    let tail = &args[1..];
    match name {
        "help" | "--help" | "-h" => {
            print_usage();
            std::process::exit(0);
        }
        "--version" | "-V" | "version" => Ok(Some(Subcommand::PrintVersion)),
        "migrate" | "backup" | "verify" | "repair" | "dump" | "fsck" => {
            Ok(Some(Subcommand::NotImplemented {
                name: name.to_string(),
            }))
        }
        "restore" => parse_restore_args(tail)
            .map(|args| Some(Subcommand::Restore(args)))
            .map_err(|e| e.to_string()),
        "regen-certs" => {
            let flags = parse_flags(tail)?;
            let data_dir = PathBuf::from(super::args::required(&flags, "data-dir")?);
            let node_id: u64 = super::args::required(&flags, "node-id")?
                .parse()
                .map_err(|_| "--node-id must be an integer".to_string())?;
            Ok(Some(Subcommand::RegenCerts { data_dir, node_id }))
        }
        "rotate-ca" => {
            // Sub-mode: `--stage` or `--finalize --remove <fp>`.
            let flags = parse_flags(tail)?;
            if flags.contains_key("stage") {
                let data_dir = PathBuf::from(super::args::required(&flags, "data-dir")?);
                Ok(Some(Subcommand::RotateCaStage { data_dir }))
            } else if flags.contains_key("finalize") {
                let remove = super::args::required(&flags, "remove")?.clone();
                Ok(Some(Subcommand::RotateCaFinalize {
                    remove_fingerprint: remove,
                }))
            } else {
                Err("rotate-ca requires --stage or --finalize --remove <fingerprint>".into())
            }
        }
        "healthcheck" => {
            let port = healthcheck::parse_port(tail)?;
            Ok(Some(Subcommand::Healthcheck { port }))
        }
        "join-token" => {
            let flags = parse_flags(tail)?;
            if !flags.contains_key("create") {
                return Err("join-token requires --create".into());
            }
            let data_dir = PathBuf::from(super::args::required(&flags, "data-dir")?);
            let for_node: u64 = super::args::required(&flags, "for-node")?
                .parse()
                .map_err(|_| "--for-node must be an integer".to_string())?;
            let ttl =
                super::args::parse_duration(flags.get("ttl").map(|s| s.as_str()).unwrap_or("10m"))?;
            Ok(Some(Subcommand::JoinTokenCreate {
                data_dir,
                for_node,
                ttl,
            }))
        }
        _ => Ok(None),
    }
}

/// Execute a parsed subcommand. Returns process exit code.
pub fn run_subcommand(cmd: Subcommand) -> i32 {
    match cmd {
        Subcommand::RegenCerts { data_dir, node_id } => {
            match regen_certs::run(&data_dir, node_id) {
                Ok(()) => 0,
                Err(e) => {
                    eprintln!("error: {e}");
                    1
                }
            }
        }
        Subcommand::RotateCaStage { data_dir } => match rotate_ca::stage(&data_dir) {
            Ok(()) => 0,
            Err(e) => {
                eprintln!("error: {e}");
                1
            }
        },
        Subcommand::RotateCaFinalize { remove_fingerprint } => {
            match rotate_ca::finalize(&remove_fingerprint) {
                Ok(()) => 0,
                Err(e) => {
                    eprintln!("error: {e}");
                    1
                }
            }
        }
        Subcommand::JoinTokenCreate {
            data_dir,
            for_node,
            ttl,
        } => match join_token::create(&data_dir, for_node, ttl) {
            Ok(()) => 0,
            Err(e) => {
                eprintln!("error: {e}");
                1
            }
        },
        Subcommand::Healthcheck { port } => healthcheck::run(port),
        Subcommand::Restore(args) => restore::run(args),
        Subcommand::PrintVersion => {
            print!("{}", format_version_block());
            0
        }
        Subcommand::NotImplemented { name } => {
            let desc = stub_description(&name);
            eprintln!("error: {desc} not yet implemented");
            1
        }
    }
}

/// Returns the enriched version block printed by `--version` / `-V` / `version`.
///
/// Extracted as a pure function so unit tests can assert on the output without
/// capturing stdout.
pub(crate) fn format_version_block() -> String {
    use crate::version::{
        BUILD_DATE, BUILD_PROFILE, GIT_COMMIT, RUST_VERSION, VERSION, WIRE_FORMAT_VERSION,
    };
    format!(
        "nodedb {VERSION}\ngit commit:    {GIT_COMMIT}\nbuild date:    {BUILD_DATE}\nbuild profile: {BUILD_PROFILE}\nrust version:  {RUST_VERSION}\nwire format:   {WIRE_FORMAT_VERSION}\n"
    )
}

fn print_usage() {
    println!(
        "nodedb — NodeDB server + operator tooling

USAGE:
    nodedb [CONFIG_FILE]                     Run the server (default mode)
    nodedb --version                         Print version and exit
    nodedb regen-certs --data-dir D --node-id N
                                             Reissue this node's cert under the existing CA
    nodedb rotate-ca --stage --data-dir D    Generate a new CA, write to ca.d/, emit staged bundle
    nodedb rotate-ca --finalize --remove FP  Ask the running node to remove CA with fingerprint FP
    nodedb join-token --create --data-dir D --for-node N [--ttl 10m]
                                             Emit a one-time HMAC token for a joining node
    nodedb healthcheck [--port N]            Probe local HTTP /health (exit 0=healthy, 1=unhealthy)
    nodedb restore --config C (--target-time T | --target-lsn N) [--incarnation I] [--dry-run]
                                             Restore this node offline into the empty data dir of
                                             config C: the newest base snapshot at or below the
                                             target plus archived WAL cut at the target. T is
                                             RFC 3339 or epoch s/ms/us. --dry-run prints the plan
    nodedb restore --config C --cluster --restore-point ID [--incarnation I] [--dry-run]
                                             This node's part of a cluster restore to restore
                                             point ID. Stop every node, then run it on each
    nodedb help                              Print this message

RESERVED (not yet implemented):
    nodedb migrate                           Schema/data migration
    nodedb backup                            Online backup
    nodedb verify                            Consistency check
    nodedb repair                            Repair corrupted data
    nodedb dump                              Logical export
    nodedb fsck                              Filesystem consistency check"
    );
}

#[cfg(test)]
#[path = "dispatch_tests.rs"]
mod tests;
