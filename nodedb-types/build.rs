// SPDX-License-Identifier: Apache-2.0

//! Emits `NODEDB_WIRE_BUILD_ID`: the short git commit hash, or
//! `CARGO_PKG_VERSION` when git is unavailable (a crates.io build).
//!
//! Commit only — never the dirty-tree state, which would force a rebuild of
//! every dependent crate on every uncommitted edit.

use std::process::Command;

fn main() {
    let build_id =
        git_commit().unwrap_or_else(|| std::env::var("CARGO_PKG_VERSION").unwrap_or_default());
    println!("cargo:rustc-env=NODEDB_WIRE_BUILD_ID={build_id}");

    for path in git_head_ref_paths() {
        println!("cargo:rerun-if-changed={path}");
    }
}

/// Short hash of the current commit, or `None` when git is unavailable.
fn git_commit() -> Option<String> {
    git(&["rev-parse", "--short", "HEAD"])
}

/// The files whose change moves the current commit. Each path is resolved by
/// `git`, because a linked worktree keeps `HEAD` in its own git directory and
/// its refs in the shared one. Only existing files are returned: Cargo reruns
/// on every build for a watched path that does not exist.
///
/// `logs/HEAD` covers a commit on a packed branch, which creates a loose ref
/// and leaves `HEAD` and `packed-refs` unchanged. Empty outside a git checkout.
fn git_head_ref_paths() -> Vec<String> {
    let mut names = vec!["HEAD".to_owned(), "logs/HEAD".to_owned()];
    if let Some(branch) = git(&["symbolic-ref", "-q", "HEAD"]) {
        names.push(branch);
        names.push("packed-refs".to_owned());
    }
    names
        .iter()
        .filter_map(|name| git(&["rev-parse", "--path-format=absolute", "--git-path", name]))
        .filter(|path| std::path::Path::new(path).exists())
        .collect()
}

/// Trimmed output of a successful, non-empty `git` command.
fn git(args: &[&str]) -> Option<String> {
    let output = Command::new("git").args(args).output().ok()?;
    if !output.status.success() {
        return None;
    }
    let text = String::from_utf8(output.stdout).ok()?.trim().to_owned();
    (!text.is_empty()).then_some(text)
}
