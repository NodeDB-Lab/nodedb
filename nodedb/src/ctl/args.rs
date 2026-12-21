// SPDX-License-Identifier: BUSL-1.1

//! Minimal flag parser shared by all subcommands.
//!
//! The operator CLI needs two kinds of long-form flags:
//!
//! - Key-value: `--data-dir /var/nodedb`, `--node-id 3`, `--ttl 10m`
//! - Boolean (presence-only): `--stage`, `--finalize`, `--create`
//!
//! A flag is treated as boolean when its next token is absent or starts
//! with `--`. Boolean flags are stored with an empty-string value so
//! callers can use `flags.contains_key("stage")` for presence checks.
//! Pulling in clap would be heavy for this surface; a small parser
//! is enough and keeps the binary's compile-time cost unchanged.

use std::collections::HashMap;

/// Parse a list of `--key [value]` arguments into a map.
///
/// Each `--flag` is consumed as:
/// - **key-value** when the next token exists and does not start with `--`
/// - **boolean** (stored with value `""`) when the next token is absent
///   or starts with `--`
///
/// Repeated flags overwrite. Returns an error for unrecognised tokens
/// (positional args, single-dash shortflags) so operators get a clear
/// message instead of silent ignore.
pub fn parse_flags(args: &[String]) -> Result<HashMap<String, String>, String> {
    let mut map = HashMap::new();
    let mut i = 0;
    while i < args.len() {
        let a = &args[i];
        if let Some(name) = a.strip_prefix("--") {
            if let Some(value) = args.get(i + 1).filter(|n| !n.starts_with("--")) {
                map.insert(name.to_string(), value.clone());
                i += 2;
            } else {
                // Boolean flag — no value token follows.
                map.insert(name.to_string(), String::new());
                i += 1;
            }
        } else {
            return Err(format!("unexpected argument: {a}"));
        }
    }
    Ok(map)
}

/// Return `true` if a boolean (value-less) flag is present in `args`.
///
/// Boolean flags have no value argument — they are present or absent.
/// Example: `rotate-ca --stage --data-dir /var/nodedb`
pub fn has_bool_flag(args: &[String], name: &str) -> bool {
    let needle = format!("--{name}");
    args.iter().any(|a| a == &needle)
}

/// Require a flag and return its value, or produce a uniform error.
pub fn required<'a>(flags: &'a HashMap<String, String>, name: &str) -> Result<&'a String, String> {
    flags
        .get(name)
        .ok_or_else(|| format!("missing required flag --{name}"))
}

/// Parse a human-friendly duration string (`10s`, `5m`, `2h`). No
/// fractional units. Used by `--ttl`.
pub fn parse_duration(s: &str) -> Result<std::time::Duration, String> {
    let (num_str, unit) = s.split_at(
        s.find(|c: char| !c.is_ascii_digit())
            .ok_or_else(|| format!("duration needs a unit suffix (s/m/h): {s}"))?,
    );
    let n: u64 = num_str
        .parse()
        .map_err(|_| format!("bad duration number: {s}"))?;
    let secs = match unit {
        "s" => n,
        "m" => n
            .checked_mul(60)
            .ok_or_else(|| format!("duration overflows u64 seconds: {s}"))?,
        "h" => n
            .checked_mul(3600)
            .ok_or_else(|| format!("duration overflows u64 seconds: {s}"))?,
        other => return Err(format!("unknown duration unit {other:?} (expected s/m/h)")),
    };
    Ok(std::time::Duration::from_secs(secs))
}

#[cfg(test)]
#[path = "args_tests.rs"]
mod tests;
