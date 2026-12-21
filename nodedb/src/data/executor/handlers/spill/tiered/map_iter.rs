// SPDX-License-Identifier: BUSL-1.1

//! Merged scan over a tiered map's hot tier and runs.
//!
//! The scan yields each key once, with its newest version, in key-byte
//! order. It streams every run through one bounded buffer and holds one
//! record per run. Runs open on the first `next`, so building a scan does
//! no I/O. A scan with a start key reads one index page per run through the
//! map's block reader to find its start block.

use std::borrow::Cow;
use std::path::Path;

use super::map::{Hot, TieredKey, TieredMap, TieredValue, encode_key};
use crate::data::executor::handlers::spill::run::record::decode_value;
use crate::data::executor::handlers::spill::run::{BlockReader, RunRecord, RunStream, SortedRun};

/// Which keys a scan yields.
#[derive(Debug, Clone, Default)]
pub(in crate::data::executor) struct ScanBounds {
    /// Yield only keys whose bytes sort after these.
    pub after: Option<Vec<u8>>,
    /// Yield only keys whose bytes start with these.
    pub prefix: Option<Vec<u8>>,
}

impl ScanBounds {
    fn admits(&self, key: &[u8]) -> bool {
        self.after.as_deref().is_none_or(|after| key > after)
            && self
                .prefix
                .as_deref()
                .is_none_or(|prefix| key.starts_with(prefix))
    }

    /// Whether `key` and every later key fall outside the prefix.
    fn past_end(&self, key: &[u8]) -> bool {
        self.prefix
            .as_deref()
            .is_some_and(|prefix| !key.starts_with(prefix) && key > prefix)
    }

    fn start_key(&self) -> Option<&[u8]> {
        self.after.as_deref().or(self.prefix.as_deref())
    }
}

enum State {
    Fresh,
    Running,
    Done,
}

struct Cursor {
    stream: RunStream,
    head: Option<RunRecord>,
}

/// A merged scan. See the module doc.
pub(in crate::data::executor) struct TieredIter<'a, K, V> {
    hot: std::vec::IntoIter<(Vec<u8>, &'a K, &'a Hot<V>)>,
    hot_head: Option<(Vec<u8>, &'a K, &'a Hot<V>)>,
    runs: &'a [SortedRun],
    /// Reads the index page a start key needs. `None` for a scan with no
    /// start key.
    reader: Option<&'a BlockReader>,
    cursors: Vec<Cursor>,
    bounds: ScanBounds,
    state: State,
    /// A hot key that did not encode. The first `next` returns it.
    hot_error: Option<crate::Error>,
}

impl<K: TieredKey, V: TieredValue> TieredMap<K, V> {
    /// Scan every key within `bounds`. `reader` reads the index page each
    /// run needs to start at the bounds' start key.
    pub(in crate::data::executor) fn scan<'a>(
        &'a self,
        bounds: ScanBounds,
        reader: &'a BlockReader,
    ) -> TieredIter<'a, K, V> {
        self.iter_with(bounds, Some(reader))
    }

    /// Scan every key.
    pub(in crate::data::executor) fn iter(&self) -> TieredIter<'_, K, V> {
        self.iter_with(ScanBounds::default(), None)
    }

    fn iter_with<'a>(
        &'a self,
        bounds: ScanBounds,
        reader: Option<&'a BlockReader>,
    ) -> TieredIter<'a, K, V> {
        TieredIter {
            hot: Vec::new().into_iter(),
            hot_head: None,
            runs: &self.runs,
            reader,
            cursors: Vec::new(),
            bounds,
            state: State::Fresh,
            hot_error: None,
        }
        .with_hot(&self.hot)
    }
}

impl<'a, K: TieredKey, V: TieredValue> TieredIter<'a, K, V> {
    fn with_hot(mut self, hot: &'a hashbrown::HashMap<K, Hot<V>>) -> Self {
        let mut sorted = Vec::with_capacity(hot.len());
        for (key, version) in hot {
            match encode_key(key) {
                Ok(bytes) => {
                    if self.bounds.admits(&bytes) {
                        sorted.push((bytes, key, version));
                    }
                }
                Err(e) => {
                    self.hot_error = Some(e);
                    break;
                }
            }
        }
        sorted.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        self.hot = sorted.into_iter();
        self.hot_head = self.hot.next();
        self
    }

    fn open(&mut self) -> crate::Result<()> {
        if let Some(e) = self.hot_error.take() {
            return Err(e);
        }
        let start = self.bounds.start_key().map(<[u8]>::to_vec);
        for run in self.runs {
            // With no reader the stream starts at the run's first record,
            // and `first_admitted` skips the records before the bounds.
            let mut stream = match (start.as_deref(), self.reader) {
                (Some(key), Some(reader)) => RunStream::from_key(run, key, reader)?,
                _ => RunStream::from_start(run)?,
            };
            let head = Self::first_admitted(&mut stream, &self.bounds)?;
            self.cursors.push(Cursor { stream, head });
        }
        Ok(())
    }

    fn first_admitted(
        stream: &mut RunStream,
        bounds: &ScanBounds,
    ) -> crate::Result<Option<RunRecord>> {
        while let Some(record) = stream.next_record()? {
            if bounds.admits(&record.key) {
                return Ok(Some(record));
            }
            if bounds.past_end(&record.key) {
                return Ok(None);
            }
        }
        Ok(None)
    }

    fn step(&mut self) -> crate::Result<Option<(K, Cow<'a, V>)>> {
        let mut min: Option<Vec<u8>> = self.hot_head.as_ref().map(|(bytes, _, _)| bytes.clone());
        for cursor in &self.cursors {
            if let Some(record) = &cursor.head
                && min.as_ref().is_none_or(|m| record.key < *m)
            {
                min = Some(record.key.clone());
            }
        }
        let Some(min) = min else {
            return Ok(None);
        };
        if self.bounds.past_end(&min) {
            return Ok(None);
        }

        let item = match &self.hot_head {
            Some((bytes, key, version)) if *bytes == min => {
                let key: &'a K = key;
                let version: &'a Hot<V> = version;
                Some((key.clone(), Cow::Borrowed(&version.value)))
            }
            _ => None,
        };
        let item = match item {
            Some(item) => item,
            None => {
                let mut found = None;
                for (index, cursor) in self.cursors.iter().enumerate().rev() {
                    if let Some(record) = &cursor.head
                        && record.key == min
                    {
                        found = Some((index, record));
                        break;
                    }
                }
                let Some((index, record)) = found else {
                    return Ok(None);
                };
                let path = self.runs.get(index).map_or(Path::new(""), SortedRun::path);
                let key: K = decode_value(path, &record.key)?;
                let value: V = decode_value(path, &record.value)?;
                (key, Cow::Owned(value))
            }
        };

        if self
            .hot_head
            .as_ref()
            .is_some_and(|(bytes, _, _)| *bytes == min)
        {
            self.hot_head = self.hot.next();
        }
        for cursor in &mut self.cursors {
            while cursor.head.as_ref().is_some_and(|record| record.key == min) {
                cursor.head = cursor.stream.next_record()?;
            }
            if let Some(record) = &cursor.head
                && !self.bounds.admits(&record.key)
            {
                cursor.head = None;
            }
        }
        Ok(Some(item))
    }
}

impl<'a, K: TieredKey, V: TieredValue> Iterator for TieredIter<'a, K, V> {
    type Item = crate::Result<(K, Cow<'a, V>)>;

    fn next(&mut self) -> Option<Self::Item> {
        if matches!(self.state, State::Done) {
            return None;
        }
        if matches!(self.state, State::Fresh) {
            self.state = State::Running;
            if let Err(e) = self.open() {
                self.state = State::Done;
                return Some(Err(e));
            }
        }
        match self.step() {
            Ok(Some(item)) => Some(Ok(item)),
            Ok(None) => {
                self.state = State::Done;
                None
            }
            Err(e) => {
                self.state = State::Done;
                Some(Err(e))
            }
        }
    }
}

#[cfg(test)]
#[path = "map_iter_tests.rs"]
mod tests;
