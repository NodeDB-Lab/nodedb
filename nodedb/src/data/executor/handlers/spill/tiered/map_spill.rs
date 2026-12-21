// SPDX-License-Identifier: BUSL-1.1

//! Writing a tiered map's hot tier as a run, merging runs, and rolling the
//! map back to a journal position.
//!
//! A merge keeps every version, ordered by key bytes and then by seq
//! newest first, so a later rollback can still drop the versions written
//! after its marker. Runs merge by level: [`MERGE_FANOUT`] runs of one
//! level at the newest end merge into one run of the next level, so a key
//! is rewritten once per level and the run count stays logarithmic.

use super::map::{Hot, TieredKey, TieredMap, TieredValue, encode_key};
use super::space::SpillSpace;
use crate::data::executor::handlers::spill::run::record::{RunRecordRef, encode_value};
use crate::data::executor::handlers::spill::run::{
    RunRecord, RunStream, SortedRun, SortedRunWriter,
};

/// Runs of one level that merge into one run of the next level.
const MERGE_FANOUT: usize = 8;

impl<K: TieredKey, V: TieredValue> TieredMap<K, V> {
    /// Write the hot tier as one sorted run tagged `tag`, clear the hot
    /// tier, and merge runs that reached [`MERGE_FANOUT`]. A hot tier with
    /// no entry writes nothing.
    pub(in crate::data::executor) fn spill(
        &mut self,
        space: &mut SpillSpace,
        tag: &str,
    ) -> crate::Result<()> {
        if self.hot.is_empty() {
            return Ok(());
        }
        let path = space.next_path(tag)?;
        let run = {
            let mut keyed: Vec<(Vec<u8>, &Hot<V>)> = self
                .hot
                .iter()
                .map(|(key, hot)| Ok((encode_key(key)?, hot)))
                .collect::<crate::Result<_>>()?;
            keyed.sort_unstable_by(|a, b| a.0.cmp(&b.0));
            let mut writer = SortedRunWriter::create(path, 0)?;
            for (key_bytes, hot) in &keyed {
                let value =
                    match encode_value(std::path::Path::new(super::map::HOT_TIER), &hot.value) {
                        Ok(value) => value,
                        Err(err) => {
                            writer.abort_charged(space.lease_mut());
                            return Err(err.into());
                        }
                    };
                if let Err(err) = writer.push_charged(
                    RunRecordRef {
                        key: key_bytes,
                        seq: hot.seq,
                        value: &value,
                    },
                    space.lease_mut(),
                ) {
                    writer.abort_charged(space.lease_mut());
                    return Err(err);
                }
            }
            writer.finish_charged(space.lease_mut())?
        };
        self.hot.clear();
        self.hot_bytes = 0;
        if let Some(run) = run {
            self.runs.push(run);
        }
        self.merge_full_levels(space, tag)
    }

    /// Merge the newest runs while [`MERGE_FANOUT`] of them share a level.
    fn merge_full_levels(&mut self, space: &mut SpillSpace, tag: &str) -> crate::Result<()> {
        loop {
            let Some(level) = self.runs.last().map(SortedRun::level) else {
                return Ok(());
            };
            let same = self
                .runs
                .iter()
                .rev()
                .take_while(|run| run.level() == level)
                .count();
            if same < MERGE_FANOUT {
                return Ok(());
            }
            let start = self.runs.len() - same;
            let path = space.next_path(tag)?;
            let merged = merge_runs(
                self.runs.get(start..).unwrap_or_default(),
                path,
                level + 1,
                space,
            )?;
            let replaced: Vec<SortedRun> = self.runs.drain(start..).collect();
            if let Some(run) = merged {
                self.runs.push(run);
            }
            for run in replaced {
                let bytes = run.byte_len();
                run.remove()?;
                space.release(bytes);
            }
        }
    }

    /// Drop every version written at or after journal position `bound`: the
    /// hot versions, and the run records. A run with no version left goes;
    /// a run with some versions left is rewritten without the others.
    pub(in crate::data::executor) fn rollback(
        &mut self,
        bound: u64,
        space: &mut SpillSpace,
        tag: &str,
    ) -> crate::Result<()> {
        if !self.runs.iter().all(|run| run.max_seq() < bound) {
            self.rollback_runs(bound, space, tag)?;
        }
        let late: Vec<K> = self
            .hot
            .iter()
            .filter(|(_, hot)| hot.seq >= bound)
            .map(|(key, _)| key.clone())
            .collect();
        for key in &late {
            self.remove_hot(key);
        }
        Ok(())
    }

    /// Rewrite or drop runs touching `seq >= bound`, preserving oldest-first
    /// order across untouched and rewritten runs.
    fn rollback_runs(
        &mut self,
        bound: u64,
        space: &mut SpillSpace,
        tag: &str,
    ) -> crate::Result<()> {
        enum RunAction {
            Keep,
            Drop,
            Replace(SortedRun),
        }

        let mut actions = Vec::with_capacity(self.runs.len());
        let cleanup = |actions: Vec<RunAction>, space: &mut SpillSpace| {
            for action in actions {
                if let RunAction::Replace(temp) = action {
                    let bytes = temp.byte_len();
                    let _ = temp.remove();
                    space.release(bytes);
                }
            }
        };

        for run in &self.runs {
            let action = if run.max_seq() < bound {
                RunAction::Keep
            } else if run.min_seq() >= bound {
                RunAction::Drop
            } else {
                let path = match space.next_path(tag) {
                    Ok(path) => path,
                    Err(err) => {
                        cleanup(actions, space);
                        return Err(err);
                    }
                };
                match filter_run(run, bound, path, space) {
                    Ok(Some(filtered)) => RunAction::Replace(filtered),
                    Ok(None) => RunAction::Drop,
                    Err(err) => {
                        cleanup(actions, space);
                        return Err(err);
                    }
                }
            };
            actions.push(action);
        }

        let runs = std::mem::take(&mut self.runs);
        for (run, action) in runs.into_iter().zip(actions) {
            match action {
                RunAction::Keep => self.runs.push(run),
                RunAction::Drop => retire_run(run, space)?,
                RunAction::Replace(filtered) => {
                    self.runs.push(filtered);
                    retire_run(run, space)?;
                }
            }
        }
        Ok(())
    }
}

fn retire_run(run: SortedRun, space: &mut SpillSpace) -> crate::Result<()> {
    let bytes = run.byte_len();
    let res = run.remove();
    space.release(bytes);
    res
}

/// Rewrite `run` keeping only the versions written before `bound`.
fn filter_run(
    run: &SortedRun,
    bound: u64,
    path: std::path::PathBuf,
    space: &mut SpillSpace,
) -> crate::Result<Option<SortedRun>> {
    let mut stream = RunStream::from_start(run)?;
    let mut writer = SortedRunWriter::create(path, run.level())?;
    loop {
        match stream.next_record() {
            Ok(Some(record)) => {
                if record.seq < bound
                    && let Err(err) = writer.push_charged(record.as_ref(), space.lease_mut())
                {
                    writer.abort_charged(space.lease_mut());
                    return Err(err);
                }
            }
            Ok(None) => break,
            Err(err) => {
                writer.abort_charged(space.lease_mut());
                return Err(err);
            }
        }
    }
    writer.finish_charged(space.lease_mut())
}

/// Merge `runs` (oldest first) into one run of `level`, keeping every
/// version.
fn merge_runs(
    runs: &[SortedRun],
    path: std::path::PathBuf,
    level: u8,
    space: &mut SpillSpace,
) -> crate::Result<Option<SortedRun>> {
    let mut writer = SortedRunWriter::create(path, level)?;
    let mut cursors: Vec<(RunStream, Option<RunRecord>)> = Vec::with_capacity(runs.len());
    for run in runs {
        let mut stream = match RunStream::from_start(run) {
            Ok(s) => s,
            Err(err) => {
                writer.abort_charged(space.lease_mut());
                return Err(err);
            }
        };
        let head = match stream.next_record() {
            Ok(h) => h,
            Err(err) => {
                writer.abort_charged(space.lease_mut());
                return Err(err);
            }
        };
        cursors.push((stream, head));
    }
    loop {
        // The smallest key, newest version first. Across runs, versions of
        // one key grow newer with the run index, and seq orders them.
        let mut best: Option<usize> = None;
        for (index, (_, head)) in cursors.iter().enumerate() {
            let Some(record) = head else {
                continue;
            };
            let better = match best.and_then(|b| cursors.get(b)?.1.as_ref()) {
                None => true,
                Some(current) => match record.key.cmp(&current.key) {
                    std::cmp::Ordering::Less => true,
                    std::cmp::Ordering::Equal => record.seq > current.seq,
                    std::cmp::Ordering::Greater => false,
                },
            };
            if better {
                best = Some(index);
            }
        }
        let Some(index) = best else {
            break;
        };
        let Some((stream, head)) = cursors.get_mut(index) else {
            break;
        };
        if let Some(record) = head.take()
            && let Err(err) = writer.push_charged(record.as_ref(), space.lease_mut())
        {
            writer.abort_charged(space.lease_mut());
            return Err(err);
        }
        *head = match stream.next_record() {
            Ok(h) => h,
            Err(err) => {
                writer.abort_charged(space.lease_mut());
                return Err(err);
            }
        };
    }
    writer.finish_charged(space.lease_mut())
}

#[cfg(test)]
#[path = "map_spill_tests.rs"]
mod tests;
