// SPDX-License-Identifier: BUSL-1.1

//! Length-bounded ILP line reading.
//!
//! `AsyncBufReadExt::read_until` grows its output without limit while it hunts
//! for a delimiter, so a client that never sends a newline can drive one
//! connection into unbounded allocation. This reader enforces the cap against
//! the bytes it is about to copy, before copying them.

use tokio::io::{AsyncBufRead, AsyncBufReadExt};

/// Read one ILP line without allowing `BufReader` to allocate beyond the
/// configured line limit while it searches for a newline.
///
/// Returns `Ok(true)` when a complete line (or a final unterminated one) is in
/// `line_buf`, and `Ok(false)` at a clean EOF with nothing buffered.
///
/// Cancel-safe: the only await is `fill_buf`, and nothing is copied out of the
/// reader or consumed from it until after that await has returned, so being
/// dropped inside a `select!` can neither lose nor duplicate bytes.
pub(super) async fn read_bounded_ilp_line<R>(
    reader: &mut R,
    line_buf: &mut Vec<u8>,
    max_line_bytes: usize,
) -> std::io::Result<bool>
where
    R: AsyncBufRead + Unpin,
{
    loop {
        let (consumed, complete) = {
            let available = reader.fill_buf().await?;
            if available.is_empty() {
                return Ok(!line_buf.is_empty());
            }
            let consumed = available
                .iter()
                .position(|byte| *byte == b'\n')
                .map_or(available.len(), |position| position + 1);
            if consumed > max_line_bytes.saturating_sub(line_buf.len()) {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "ILP line exceeds maximum length",
                ));
            }
            line_buf.extend_from_slice(&available[..consumed]);
            (
                consumed,
                consumed < available.len() || available[consumed - 1] == b'\n',
            )
        };
        reader.consume(consumed);
        if complete {
            return Ok(true);
        }
    }
}

#[cfg(test)]
#[path = "ilp_line_read_tests.rs"]
mod tests;
