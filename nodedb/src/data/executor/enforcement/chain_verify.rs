// SPDX-License-Identifier: BUSL-1.1

//! Walking a collection's hash chain in install order, from genesis.
//!
//! Storage yields rows in key order, and key order is not install order. The
//! walk therefore takes two passes over the rows:
//!
//! 1. [`ChainWalk::index`] records each row's position (`_chain_seq`) and
//!    stored link.
//! 2. [`ChainWalk::check`] recomputes each row's link from its predecessor's
//!    stored link, its position, and its own canonical contents.
//!
//! [`ChainWalk::finish`] then checks that every position from 1 to the
//! collection's head is held, and that the last link equals the head. The
//! verdict names the first break in install order. Memory is one position
//! entry per row. Row bodies are never held.

use std::collections::BTreeMap;

use crate::types::hash_chain::{ChainBreak, ChainHead, ChainVerdict, GENESIS_HASH};

use super::hash_chain::compute_chain_hash;

/// Verifies one collection's chain against its persisted head.
pub(in crate::data::executor) struct ChainWalk {
    head: ChainHead,
    /// Position → (row id, stored link).
    links: BTreeMap<u64, (String, String)>,
    /// The earliest break found so far.
    first: Option<ChainBreak>,
}

impl ChainWalk {
    pub(in crate::data::executor) fn new(head: ChainHead) -> Self {
        Self {
            head,
            links: BTreeMap::new(),
            first: None,
        }
    }

    /// Pass one: record where `row_id` sits in the chain.
    ///
    /// A row with no link, a position outside `1..=head`, or a position
    /// another row already holds is a break. A row outside the chain is
    /// reported at the position after the head.
    pub(in crate::data::executor) fn index(&mut self, row_id: &str, link: Option<&ChainHead>) {
        let Some(link) = link else {
            self.note(ChainBreak {
                index: self.head.seq,
                document_id: Some(row_id.to_string()),
                expected: None,
                found: None,
            });
            return;
        };
        if link.seq == 0 || link.seq > self.head.seq {
            self.note(ChainBreak {
                index: link.seq.min(self.head.seq),
                document_id: Some(row_id.to_string()),
                expected: None,
                found: Some(link.hash.clone()),
            });
            return;
        }
        if self.links.contains_key(&link.seq) {
            self.note(ChainBreak {
                index: link.seq - 1,
                document_id: Some(row_id.to_string()),
                expected: None,
                found: Some(link.hash.clone()),
            });
            return;
        }
        self.links
            .insert(link.seq, (row_id.to_string(), link.hash.clone()));
    }

    /// Pass two: recompute the link of a row pass one placed.
    ///
    /// `contents` are the row's canonical contents. A row whose predecessor
    /// is missing is skipped here: [`Self::finish`] reports the gap.
    pub(in crate::data::executor) fn check(
        &mut self,
        row_id: &str,
        link: &ChainHead,
        contents: &[u8],
    ) {
        match self.links.get(&link.seq) {
            Some((placed, _)) if placed == row_id => {}
            _ => return,
        }
        let prev = if link.seq == 1 {
            GENESIS_HASH
        } else {
            match self.links.get(&(link.seq - 1)) {
                Some((_, hash)) => hash.as_str(),
                None => return,
            }
        };
        let expected = compute_chain_hash(prev, link.seq, contents);
        if expected != link.hash {
            self.note(ChainBreak {
                index: link.seq - 1,
                document_id: Some(row_id.to_string()),
                expected: Some(expected),
                found: Some(link.hash.clone()),
            });
        }
    }

    /// The verdict after both passes.
    pub(in crate::data::executor) fn finish(mut self) -> ChainVerdict {
        if let Some(missing) = (1..=self.head.seq).find(|seq| !self.links.contains_key(seq)) {
            self.note(ChainBreak {
                index: missing - 1,
                document_id: None,
                expected: None,
                found: None,
            });
        } else if let Some((row_id, stored)) = self.links.get(&self.head.seq)
            && *stored != self.head.hash
        {
            // Every link recomputes, yet the last one is not the head: the
            // chain was rewritten from some row onward.
            let brk = ChainBreak {
                index: self.head.seq - 1,
                document_id: Some(row_id.clone()),
                expected: Some(self.head.hash.clone()),
                found: Some(stored.clone()),
            };
            self.note(brk);
        }
        let entries = self
            .first
            .as_ref()
            .map_or(self.head.seq, |brk| brk.index.min(self.head.seq));
        let last_hash = self
            .links
            .get(&entries)
            .map_or_else(|| GENESIS_HASH.to_string(), |(_, hash)| hash.clone());
        ChainVerdict {
            entries,
            last_hash,
            broken: self.first,
        }
    }

    /// Keep `brk` when it precedes every break found so far.
    fn note(&mut self, brk: ChainBreak) {
        if self
            .first
            .as_ref()
            .is_none_or(|first| brk.index < first.index)
        {
            self.first = Some(brk);
        }
    }
}

#[cfg(test)]
#[path = "chain_verify_tests.rs"]
mod tests;
