// SPDX-License-Identifier: BUSL-1.1

//! The `(FUEL = n, MEMORY = n)` list of `CREATE FUNCTION ... WITH` and
//! `ALTER FUNCTION ... SET`. Input it does not understand is refused.

use super::config::WasmConfig;

/// The limits one list names. `None` keeps the current or default value.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct WasmLimits {
    pub fuel: Option<u64>,
    pub memory: Option<usize>,
}

/// Parse `list`, the text between the parentheses.
pub fn parse_limits(list: &str, config: &WasmConfig) -> crate::Result<WasmLimits> {
    let mut limits = WasmLimits::default();
    for part in list.split(',') {
        let Some((key, value)) = part.split_once('=') else {
            return Err(refused(format!(
                "expected FUEL = n or MEMORY = n, got '{}'",
                part.trim()
            )));
        };
        let (key, value) = (key.trim(), value.trim());
        if key.eq_ignore_ascii_case("FUEL") {
            let fuel = in_range("FUEL", value, 1, config.max_fuel)?;
            if limits.fuel.replace(fuel).is_some() {
                return Err(refused("FUEL is given twice".into()));
            }
        } else if key.eq_ignore_ascii_case("MEMORY") {
            let max = config.max_memory_bytes as u64;
            let memory = in_range("MEMORY", value, config.min_memory_bytes as u64, max)?;
            if limits.memory.replace(memory as usize).is_some() {
                return Err(refused("MEMORY is given twice".into()));
            }
        } else {
            return Err(refused(format!(
                "unknown limit '{key}', expected FUEL or MEMORY"
            )));
        }
    }
    Ok(limits)
}

fn in_range(name: &str, value: &str, min: u64, max: u64) -> crate::Result<u64> {
    value
        .parse::<u64>()
        .ok()
        .filter(|n| (min..=max).contains(n))
        .ok_or_else(|| {
            refused(format!(
                "{name} must be a whole number from {min} to {max}, got '{value}'"
            ))
        })
}

fn refused(detail: String) -> crate::Error {
    crate::Error::BadRequest { detail }
}

#[cfg(test)]
#[path = "limits_tests.rs"]
mod tests;
