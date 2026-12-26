// SPDX-License-Identifier: BUSL-1.1

//! Restore planning: resolve the target to an LSN, pick the base, and check
//! the archive holds every WAL record that brings the base to the target.
//!
//! Planning fetches and checks every segment it reads, and writes nothing.
//! It keeps only per-segment metadata, so memory stays bounded by one
//! segment image.

use std::collections::{BTreeSet, HashMap};

use nodedb_wal::crypto::KeyRing;

use super::archive::Archive;
use super::args::RestoreTarget;
use super::env::RestoreEnv;
use super::error::RestoreError;
use super::life::{Base, Life};
use super::node_metadata::{MetadataStep, NodeMetadata, plan_node_metadata};
use super::segment::{SegmentScan, cut_segment, scan_segment};
use super::time_coverage::resolve_time;
use super::timeline::target_ns;
use crate::storage::snapshot::SnapshotCatalog;
use crate::storage::snapshot_restore::{CoverageStep, WalCoverage};
use crate::wal::GroupMembership;

/// One archived segment the restore writes into `data_dir/wal/`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlannedSegment {
    /// Position in the archive listing the plan was made from.
    pub index: usize,
    pub first_lsn: u64,
    pub size: u64,
    /// The checksum planning verified. The write pass refuses any other.
    pub crc32c: u32,
}

/// What the cut does to the last planned segment.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CutSummary {
    pub first_lsn: u64,
    pub kept_bytes: u64,
    pub dropped_records: u64,
}

#[derive(Debug, Clone)]
pub struct RestorePlan {
    pub node_id: u64,
    pub incarnation: String,
    pub base: Base,
    pub target_lsn: u64,
    /// The requested instant of a time target, microseconds since the epoch.
    pub requested_us: Option<u64>,
    /// Commit time of the batch holding the target, when an anchor covers it.
    pub target_commit_ns: Option<u64>,
    /// Segments replay reads, in LSN order. Empty when the base alone
    /// reaches the target.
    pub segments: Vec<PlannedSegment>,
    pub cut: Option<CutSummary>,
    /// Records at or below the target whose write-abort marker lies above it.
    pub refused: Vec<u64>,
    /// Highest LSN the write-abort scan read, through the end of the archive.
    pub aborts_scanned_through: Option<u64>,
    /// A surrogate reservation the cut appends after its markers.
    pub surrogate_hwm: Option<u32>,
    /// The metadata log a node restore replays after the base. `None` for a
    /// base with no cluster catalogs, and for a cluster restore, which
    /// replays the metadata log by its own plan.
    pub metadata: Option<NodeMetadata>,
}

impl RestorePlan {
    /// Bytes of archived WAL the restore fetches.
    pub fn wal_bytes(&self) -> u64 {
        self.segments.iter().map(|seg| seg.size).sum()
    }

    /// First LSN replay needs: the one above the base's lowest core floor.
    pub fn replay_start(&self) -> u64 {
        self.base.meta.begin_lsn.as_u64().saturating_add(1)
    }
}

/// Fetches, checks and scans archived segments, keeping each scan.
pub(super) struct Scanner<'a, 'b> {
    pub(super) archive: &'a Archive<'b>,
    ring: KeyRing,
    scans: HashMap<usize, (u32, SegmentScan)>,
}

impl<'a, 'b> Scanner<'a, 'b> {
    pub(super) fn new(
        archive: &'a Archive<'b>,
        key: &nodedb_wal::crypto::WalEncryptionKey,
    ) -> Self {
        Self {
            archive,
            ring: KeyRing::new(key.clone()),
            scans: HashMap::new(),
        }
    }
}

impl Scanner<'_, '_> {
    /// Checksum and scan of the segment at `index`, kept for later calls.
    pub(super) async fn scan(&mut self, index: usize) -> Result<(u32, SegmentScan), RestoreError> {
        if let Some(hit) = self.scans.get(&index) {
            return Ok(hit.clone());
        }
        let scanned = self.fetch_and_scan(index).await?;
        self.scans.insert(index, scanned.clone());
        Ok(scanned)
    }

    /// Scan of the segment at `index`, fetched again unless held. Nothing is
    /// kept: the write-abort pass reads to the end of the archive.
    async fn scan_once(&self, index: usize) -> Result<SegmentScan, RestoreError> {
        if let Some((_, scan)) = self.scans.get(&index) {
            return Ok(scan.clone());
        }
        Ok(self.fetch_and_scan(index).await?.1)
    }

    async fn fetch_and_scan(&self, index: usize) -> Result<(u32, SegmentScan), RestoreError> {
        let fetched = self.archive.fetch(index).await?;
        let scan = scan_segment(&fetched.key, &fetched.bytes, Some(&self.ring))?;
        Ok((fetched.crc32c, scan))
    }
}

/// Plan a restore of `life` to `target`.
pub async fn plan_restore(
    env: &RestoreEnv,
    life: &Life,
    archive: &Archive<'_>,
    target: &RestoreTarget,
) -> Result<RestorePlan, RestoreError> {
    let mut scanner = Scanner::new(archive, &env.key);
    let (target_lsn, requested_us) = match target {
        RestoreTarget::Lsn(lsn) => (*lsn, None),
        RestoreTarget::Time { micros, .. } => {
            let lsn = resolve_time(
                &mut scanner,
                &life.bases,
                target_ns(*micros),
                &life.incarnation,
            )
            .await?;
            (lsn, Some(*micros))
        }
    };
    // A base whose catalogs hold a metadata entry the target drops cannot
    // serve: only a base captured before that entry does.
    let mut bases = life.bases.clone();
    loop {
        let mut plan = plan_over(&mut scanner, env, life, &bases, target_lsn, requested_us).await?;
        match plan_node_metadata(env, &plan).await? {
            MetadataStep::Absent => return Ok(plan),
            MetadataStep::Ready(metadata) => {
                plan.metadata = Some(metadata);
                return Ok(plan);
            }
            MetadataStep::BaseHolds { index } => {
                bases.retain(|base| base.metadata_captured_index < index);
                if bases.is_empty() {
                    return Err(RestoreError::NoBaseBeforeCatalogChange {
                        entry_index: index,
                        target_lsn,
                    });
                }
            }
        }
    }
}

/// Plan the WAL of a restore to `target_lsn` from the newest of `bases` that
/// serves it.
async fn plan_over(
    scanner: &mut Scanner<'_, '_>,
    env: &RestoreEnv,
    life: &Life,
    bases: &[Base],
    target_lsn: u64,
    requested_us: Option<u64>,
) -> Result<RestorePlan, RestoreError> {
    let base = find_base(bases, target_lsn)?;
    let mut plan = RestorePlan::new(env, life, base, target_lsn, requested_us);
    plan_wal(scanner, &mut plan, &[], env.alignment).await?;
    // A snapshot install replaced rows no WAL record carries, so a base from
    // before it cannot replay across it. The install forced a base after it.
    if let Some(install_lsn) = install_after_base(scanner, &plan).await? {
        let later: Vec<Base> = bases
            .iter()
            .filter(|base| base.meta.begin_lsn.as_u64() >= install_lsn)
            .cloned()
            .collect();
        let base = find_base(&later, target_lsn).map_err(|_| {
            RestoreError::NoBaseAfterSnapshotInstall {
                install_lsn,
                target_lsn,
            }
        })?;
        plan = RestorePlan::new(env, life, base, target_lsn, requested_us);
        plan_wal(scanner, &mut plan, &[], env.alignment).await?;
    }
    Ok(plan)
}

impl RestorePlan {
    /// A plan of `life` from `base` to `target_lsn`, with no WAL planned yet.
    fn new(
        env: &RestoreEnv,
        life: &Life,
        base: Base,
        target_lsn: u64,
        requested_us: Option<u64>,
    ) -> Self {
        Self {
            node_id: env.node_id,
            incarnation: life.incarnation.clone(),
            base,
            target_lsn,
            requested_us,
            target_commit_ns: None,
            segments: Vec::new(),
            cut: None,
            refused: Vec::new(),
            aborts_scanned_through: None,
            surrogate_hwm: None,
            metadata: None,
        }
    }
}

/// The LSN of the newest snapshot install above the base's floor and at or
/// below the target, `None` when `plan` replays across no install.
pub(super) async fn install_after_base(
    scanner: &Scanner<'_, '_>,
    plan: &RestorePlan,
) -> Result<Option<u64>, RestoreError> {
    let floor = plan.base.meta.begin_lsn.as_u64();
    let mut newest = None;
    for planned in &plan.segments {
        for lsn in scanner.scan_once(planned.index).await?.installs {
            if lsn > floor && lsn <= plan.target_lsn {
                newest = newest.max(Some(lsn));
            }
        }
    }
    Ok(newest)
}

/// Plan the archived WAL that brings `plan.base` to `plan.target_lsn`: the
/// segments, the records refused above the target and in `dropped`, and the
/// cut of the last segment.
pub(super) async fn plan_wal(
    scanner: &mut Scanner<'_, '_>,
    plan: &mut RestorePlan,
    dropped: &[u64],
    alignment: usize,
) -> Result<(), RestoreError> {
    if plan.replay_start() > plan.target_lsn {
        plan.target_commit_ns = commit_time_of(scanner, plan.target_lsn).await?;
        // No WAL replays, but every reservation the archive holds counts.
        plan.surrogate_hwm = plan
            .surrogate_hwm
            .max(archived_surrogate_hwm(scanner, plan.target_lsn).await?);
        return Ok(());
    }
    let archive = scanner.archive;
    let last = cover(scanner, plan).await?;
    scan_after_target(scanner, plan, last.index).await?;
    if !dropped.is_empty() {
        let first_written = plan
            .segments
            .first()
            .map_or(plan.target_lsn, |seg| seg.first_lsn);
        let mut refused: BTreeSet<u64> = plan.refused.iter().copied().collect();
        refused.extend(
            dropped
                .iter()
                .copied()
                .filter(|lsn| (first_written..=plan.target_lsn).contains(lsn)),
        );
        plan.refused = refused.into_iter().collect();
    }
    let fetched = archive.fetch(last.index).await?;
    if fetched.crc32c != last.crc32c {
        return Err(RestoreError::SegmentChanged {
            key: fetched.key,
            planned: last.crc32c,
            actual: fetched.crc32c,
        });
    }
    let cut = cut_segment(
        &fetched.key,
        &fetched.bytes,
        plan.target_lsn,
        &plan.refused,
        plan.surrogate_hwm,
        alignment,
    )?;
    plan.cut = Some(CutSummary {
        first_lsn: last.first_lsn,
        kept_bytes: cut.bytes.len() as u64,
        dropped_records: cut.dropped_records,
    });
    Ok(())
}

/// Commit time of the batch holding `target`: the first archived anchor at
/// or above it. `None` when the archive holds no such anchor.
async fn commit_time_of(
    scanner: &Scanner<'_, '_>,
    target: u64,
) -> Result<Option<u64>, RestoreError> {
    let start = scanner.archive.containing(target).unwrap_or(0);
    for index in start..scanner.archive.segments().len() {
        let scan = scanner.scan_once(index).await?;
        if let Some(anchor) = scan.anchors.iter().find(|a| a.lsn >= target) {
            return Ok(Some(anchor.hlc_wall_ns));
        }
    }
    Ok(None)
}

/// The highest surrogate the archive reserves from the segment holding
/// `from` on. `None` when none of those segments reserves one.
async fn archived_surrogate_hwm(
    scanner: &Scanner<'_, '_>,
    from: u64,
) -> Result<Option<u32>, RestoreError> {
    let start = scanner.archive.containing(from).unwrap_or(0);
    let mut hwm = None;
    for index in start..scanner.archive.segments().len() {
        hwm = hwm.max(scanner.scan_once(index).await?.surrogate_hwm);
    }
    Ok(hwm)
}

/// The newest base holding no write above `target_lsn`.
fn find_base(bases: &[Base], target_lsn: u64) -> Result<Base, RestoreError> {
    let mut catalog = SnapshotCatalog::new();
    for base in bases {
        catalog.add(base.meta.clone());
    }
    let oldest_applied_high_lsn = bases
        .iter()
        .map(|b| b.meta.applied_high_lsn.as_u64())
        .min()
        .unwrap_or(0);
    catalog
        .find_base(crate::types::Lsn::new(target_lsn))
        .and_then(|meta| {
            bases
                .iter()
                .find(|b| b.meta.snapshot_id == meta.snapshot_id)
        })
        .cloned()
        .ok_or(RestoreError::NoBaseAtOrBelow {
            target_lsn,
            oldest_applied_high_lsn,
        })
}

/// Walk the archive from the segment holding the replay start until every
/// LSN through the target is held. Returns the last segment.
pub(super) async fn cover(
    scanner: &mut Scanner<'_, '_>,
    plan: &mut RestorePlan,
) -> Result<PlannedSegment, RestoreError> {
    let archive = scanner.archive;
    let mut coverage = WalCoverage::new(plan.replay_start(), plan.target_lsn);
    let mut index = archive.containing(plan.replay_start()).unwrap_or(0);
    loop {
        let Some(segment) = archive.segments().get(index) else {
            return Err(coverage.missing(None).into());
        };
        if segment.first_lsn > plan.target_lsn {
            return Err(coverage.missing(Some(segment.first_lsn)).into());
        }
        let (crc32c, scan) = scanner.scan(index).await?;
        let step = coverage.feed(segment.first_lsn, scan.last_lsn)?;
        let planned = PlannedSegment {
            index,
            first_lsn: segment.first_lsn,
            size: segment.size,
            crc32c,
        };
        plan.segments.push(planned.clone());
        if step == CoverageStep::Covered {
            return Ok(planned);
        }
        index += 1;
    }
}

/// Read every segment from the one holding the target to the end of the
/// archive: collect write-abort markers above the target that name a record
/// the restore writes, and the commit time of the target's batch.
///
/// A write's record group is kept only whole. Every record the restore
/// writes of a group with a part above the target, or a part missing from
/// the archive, is refused, so replay applies all of the write or none of it.
pub(super) async fn scan_after_target(
    scanner: &Scanner<'_, '_>,
    plan: &mut RestorePlan,
    target_index: usize,
) -> Result<(), RestoreError> {
    let target = plan.target_lsn;
    let first_written = plan.segments.first().map_or(target, |seg| seg.first_lsn);
    let mut refused = BTreeSet::new();
    let mut groups = GroupMembership::default();
    for planned in plan.segments.iter().filter(|seg| seg.index < target_index) {
        let scan = scanner.scan_once(planned.index).await?;
        plan.surrogate_hwm = plan.surrogate_hwm.max(scan.surrogate_hwm);
        for (lsn, group) in scan.groups {
            groups.observe(lsn, group);
        }
    }
    for index in target_index..scanner.archive.segments().len() {
        let scan = scanner.scan_once(index).await?;
        // Every reservation the archive holds counts, after the target too.
        plan.surrogate_hwm = plan.surrogate_hwm.max(scan.surrogate_hwm);
        for (lsn, group) in &scan.groups {
            groups.observe(*lsn, *group);
        }
        for marker in &scan.aborts {
            if marker.marker_lsn > target && (first_written..=target).contains(&marker.aborted_lsn)
            {
                refused.insert(marker.aborted_lsn);
            }
        }
        if plan.target_commit_ns.is_none() {
            plan.target_commit_ns = scan
                .anchors
                .iter()
                .find(|a| a.lsn >= target)
                .map(|a| a.hlc_wall_ns);
        }
        if scan.last_lsn.is_some() {
            plan.aborts_scanned_through = scan.last_lsn;
        }
    }
    refused.extend(
        groups
            .broken_through(target)
            .into_iter()
            .filter(|lsn| (first_written..=target).contains(lsn)),
    );
    plan.refused = refused.into_iter().collect();
    Ok(())
}

#[cfg(test)]
#[path = "plan_tests.rs"]
pub(super) mod tests;
