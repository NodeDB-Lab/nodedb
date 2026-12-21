// SPDX-License-Identifier: BUSL-1.1

//! RESP command parsing: extract command name + args from RESP arrays.

use super::codec::RespValue;

/// A parsed RESP command with its arguments.
#[derive(Debug)]
pub struct RespCommand {
    /// Uppercase command name (e.g., "GET", "SET").
    pub name: String,
    /// Raw argument bytes (one per argument after the command name).
    pub args: Vec<Vec<u8>>,
}

impl RespCommand {
    /// Parse a RESP value (expected to be an array of bulk strings) into a command.
    ///
    /// Returns `None` if the value is not a valid command (empty array, non-array, etc.).
    pub fn parse(value: &RespValue) -> Option<Self> {
        let items = match value {
            RespValue::Array(Some(items)) if !items.is_empty() => items,
            _ => return None,
        };

        let name = match &items[0] {
            RespValue::BulkString(Some(data)) if data.is_ascii() => {
                std::str::from_utf8(data).ok()?.to_ascii_uppercase()
            }
            _ => return None,
        };

        let args = items[1..]
            .iter()
            .map(|item| match item {
                RespValue::BulkString(Some(data)) => Some(data.clone()),
                _ => None,
            })
            .collect::<Option<Vec<_>>>()?;

        Some(Self { name, args })
    }

    /// Get argument at index as bytes. Returns None if out of bounds.
    pub fn arg(&self, index: usize) -> Option<&[u8]> {
        self.args.get(index).map(|v| v.as_slice())
    }

    /// Get argument at index as UTF-8 string. Returns None if out of bounds or invalid UTF-8.
    pub fn arg_str(&self, index: usize) -> Option<&str> {
        self.args
            .get(index)
            .and_then(|v| std::str::from_utf8(v).ok())
    }

    /// Get argument at index parsed as i64.
    pub fn arg_i64(&self, index: usize) -> Option<i64> {
        self.arg_str(index).and_then(|s| s.parse().ok())
    }

    /// Number of arguments (excluding the command name).
    pub fn argc(&self) -> usize {
        self.args.len()
    }
}

#[cfg(test)]
#[path = "command_tests.rs"]
mod tests;
