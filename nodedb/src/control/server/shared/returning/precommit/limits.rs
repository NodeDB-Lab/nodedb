// SPDX-License-Identifier: BUSL-1.1

//! The response size limits and the bounded payload encoder.

use crate::data::executor::response_codec::RowsPayload;

pub(super) fn encode_rows(rows: &RowsPayload, maximum: usize) -> crate::Result<Vec<u8>> {
    let mut output = BoundedOutput {
        bytes: Vec::new(),
        maximum,
        exceeded: false,
    };
    if let Err(error) = zerompk::write_msgpack(&mut output, rows) {
        if output.exceeded {
            return Err(crate::Error::ExecutionLimitExceeded {
                detail: format!("RETURNING payload bytes exceed limit {maximum}"),
            });
        }
        return Err(crate::Error::Codec {
            detail: format!("RETURNING response serialization: {error}"),
        });
    }
    Ok(output.bytes)
}

struct BoundedOutput {
    bytes: Vec<u8>,
    maximum: usize,
    exceeded: bool,
}

impl std::io::Write for BoundedOutput {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        if bytes.len() > self.maximum.saturating_sub(self.bytes.len()) {
            self.exceeded = true;
            return Err(std::io::Error::other(
                "RETURNING payload byte limit exceeded",
            ));
        }
        self.bytes.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

pub(super) fn limit(name: &str, actual: usize, maximum: usize) -> crate::Result<()> {
    if actual > maximum {
        return Err(crate::Error::ExecutionLimitExceeded {
            detail: format!("RETURNING {name} {actual} exceeds limit {maximum}"),
        });
    }
    Ok(())
}

#[cfg(test)]
#[path = "limits_tests.rs"]
mod tests;
