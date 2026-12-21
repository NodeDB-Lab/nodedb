// SPDX-License-Identifier: BUSL-1.1

//! Cut a chunk stream's framed content into batches of whole records.
//!
//! A stream's chunks split its framed content at fixed byte counts, so a
//! record can start in one chunk and end in a later one. The batcher holds
//! the bytes of at most one batch, one chunk and one record. Each batch it
//! hands out is a run of whole records, so each decodes on its own.

use super::codec::FRAME_HEAD_BYTES;

/// Where the chunks of one stream come from, in index order.
pub trait ChunkSource {
    /// The next chunk's bytes, `None` after the last one.
    fn next_chunk(&mut self) -> crate::Result<Option<Vec<u8>>>;
}

/// An in-memory chunk list, in index order.
impl ChunkSource for std::vec::IntoIter<Vec<u8>> {
    fn next_chunk(&mut self) -> crate::Result<Option<Vec<u8>>> {
        Ok(self.next())
    }
}

/// Where the next batch ends in the held bytes.
enum Cut {
    /// The first `n` held bytes are whole records and close a batch.
    At(usize),
    /// The held bytes end before the batch closes.
    NeedMore,
}

/// Hands out a stream's content as batches of whole records.
pub struct FrameBatcher<S: ChunkSource> {
    source: S,
    /// A batch holds at most this many bytes, or one record past the bound
    /// alone.
    max_batch_bytes: usize,
    /// Bytes read from the source and not handed out yet.
    held: Vec<u8>,
    /// Whether the source handed out its last chunk.
    ended: bool,
    /// Content bytes handed out in earlier batches.
    handed_out: u64,
}

impl<S: ChunkSource> FrameBatcher<S> {
    pub fn new(source: S, max_batch_bytes: usize) -> Self {
        Self {
            source,
            max_batch_bytes: max_batch_bytes.max(FRAME_HEAD_BYTES),
            held: Vec::new(),
            ended: false,
            handed_out: 0,
        }
    }

    /// The next batch, `None` once the content ended on a record boundary.
    /// Content that ends inside a record is refused.
    pub fn next_batch(&mut self) -> crate::Result<Option<Vec<u8>>> {
        loop {
            match self.cut() {
                Cut::At(end) => {
                    let rest = self.held.split_off(end);
                    self.handed_out += end as u64;
                    return Ok(Some(std::mem::replace(&mut self.held, rest)));
                }
                Cut::NeedMore if self.ended => {
                    if self.held.is_empty() {
                        return Ok(None);
                    }
                    // Both numbers count from the content's start, so every
                    // node names the same record whatever its batch bound.
                    let start = self.last_record_start();
                    return Err(crate::Error::SegmentCorrupted {
                        detail: format!(
                            "a redo stream's content ends {} bytes into the framed record \
                             at content offset {}",
                            self.held.len() - start,
                            self.handed_out + start as u64
                        ),
                    });
                }
                Cut::NeedMore => match self.source.next_chunk()? {
                    Some(chunk) if self.held.is_empty() => self.held = chunk,
                    Some(chunk) => self.held.extend_from_slice(&chunk),
                    None => self.ended = true,
                },
            }
        }
    }

    /// The RAM the bytes read and not handed out hold.
    pub(crate) fn held_bytes(&self) -> usize {
        self.held.capacity()
    }

    /// Where the record the held bytes end inside starts, in the held bytes.
    fn last_record_start(&self) -> usize {
        let mut start = 0usize;
        while let Some(head) = self.held.get(start..start + FRAME_HEAD_BYTES) {
            let body = u32::from_le_bytes([head[1], head[2], head[3], head[4]]) as usize;
            let next = start.saturating_add(FRAME_HEAD_BYTES).saturating_add(body);
            if next > self.held.len() {
                break;
            }
            start = next;
        }
        start
    }

    /// Where the held bytes close a batch.
    fn cut(&self) -> Cut {
        let mut end = 0usize;
        while let Some(head) = self.held.get(end..end + FRAME_HEAD_BYTES) {
            let body = u32::from_le_bytes([head[1], head[2], head[3], head[4]]) as usize;
            let next = end.saturating_add(FRAME_HEAD_BYTES).saturating_add(body);
            // A record that passes the bound starts the next batch, unless it
            // is the batch's first record.
            if end > 0 && next > self.max_batch_bytes {
                return Cut::At(end);
            }
            if next > self.held.len() {
                break;
            }
            end = next;
            if end >= self.max_batch_bytes {
                return Cut::At(end);
            }
        }
        if self.ended && end > 0 && end == self.held.len() {
            return Cut::At(end);
        }
        Cut::NeedMore
    }
}

#[cfg(test)]
#[path = "batch_tests.rs"]
mod tests;
