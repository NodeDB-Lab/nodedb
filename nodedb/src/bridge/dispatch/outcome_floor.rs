// SPDX-License-Identifier: BUSL-1.1

//! The outcome floor: the highest WAL LSN at or below which every record sent
//! to a Data Plane core has a final outcome.
//!
//! A record's outcome is final when the core applied it, or refused it and its
//! `WriteAborted` marker is durable. A watermark that says "restart may skip
//! every record at or below me" is sound only at or below this floor: a record
//! above it can still be on its way to a core, or still be applying.
//!
//! ## Windows
//!
//! A write opens a [`WriteWindow`] before it mints its LSN, notes each LSN it
//! mints, and settles the window once its outcome is final. The dispatcher
//! also opens a window for every accepted request that carries a WAL LSN, and
//! settles it when the core's final response arrives. A record minted outside
//! any window must never reach a core.
//!
//! Each open window has a horizon, a lower bound on every LSN it holds back:
//!
//! - A window opened before its mint takes `max_noted + 1`. WAL LSNs strictly
//!   increase, so an LSN minted after the open exceeds every LSN noted before
//!   it.
//! - A dispatcher window takes the request's LSN.
//!
//! ## The floor
//!
//! F is the smallest open horizon minus one, or the highest noted LSN when no
//! window is open. F never decreases: each computed value is raised to the
//! last published one.
//!
//! F never passes an open mint window:
//!
//! 1. Every computed value is at most `max_noted`, so every published F is at
//!    most `max_noted`.
//! 2. A mint window opens with horizon `max_noted + 1`, above every F published
//!    before it.
//! 3. While it stays open, every computed value is at most its horizon minus
//!    one, so the published F stays below its horizon too.
//!
//! A dispatcher window whose LSN is at or below the published F cannot hold F
//! back. Its record was minted outside a window, and the floor passed it
//! before it reached the dispatcher. The open logs that record.
//!
//! ## Owned records
//!
//! A window owns every LSN it records with [`WriteWindow::own`]. A record
//! sent to a core again through [`OutcomeFloor::open_existing`] must have no
//! owner and no final outcome: an owner carries its record to an outcome, and
//! a closed owner already did. Both refuse the resend, as the floor does.
//!
//! ## Closing a window
//!
//! [`WriteWindow::settle`] states that the outcome is final.
//! [`WriteWindow::hold`] states that the record has no final outcome in this
//! process: restart replay must reach it, so the window stays open until the
//! process exits. A window dropped without either is a leak. It stays open
//! too, and the drop counts it, logs an error, and files a report.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use tracing::{error, warn};

use super::closed_lsns::ClosedLsns;
use crate::types::Lsn;

/// The node's registry of open write windows.
#[derive(Debug, Default)]
pub struct OutcomeFloor {
    windows: Mutex<Windows>,
    /// Windows dropped without a settle or a hold.
    leaked: AtomicU64,
    /// Woken each time a window closes, so a waiter re-reads the floor.
    closed: tokio::sync::Notify,
}

#[derive(Debug)]
struct OpenWindow {
    horizon: u64,
    opened_at: Instant,
    /// Held until restart: the floor stays below it by design.
    held: bool,
    /// LSNs this window owns.
    lsns: Vec<u64>,
}

#[derive(Debug, Default)]
struct Windows {
    next_ticket: u64,
    /// Each open window, by ticket. Tickets increase, so the first entry is
    /// the oldest open window.
    open: BTreeMap<u64, OpenWindow>,
    /// Number of open windows at each horizon.
    horizons: BTreeMap<u64, usize>,
    /// Highest LSN any window noted.
    max_noted: u64,
    /// Highest floor handed out.
    published: u64,
    /// Number of held windows.
    held: usize,
    /// Open windows owning each LSN.
    owners: BTreeMap<u64, usize>,
    /// LSNs above the published floor whose last owner closed. Bounded by
    /// the number of live owned LSNs, whatever the floor does.
    closed: ClosedLsns,
}

impl Windows {
    fn open(&mut self, horizon: u64) -> u64 {
        let ticket = self.next_ticket;
        self.next_ticket += 1;
        self.open.insert(
            ticket,
            OpenWindow {
                horizon,
                opened_at: Instant::now(),
                held: false,
                lsns: Vec::new(),
            },
        );
        *self.horizons.entry(horizon).or_insert(0) += 1;
        ticket
    }

    fn close(&mut self, ticket: u64) {
        let Some(window) = self.open.remove(&ticket) else {
            return;
        };
        if let Some(count) = self.horizons.get_mut(&window.horizon) {
            *count -= 1;
            if *count == 0 {
                self.horizons.remove(&window.horizon);
            }
        }
        let mut released = Vec::new();
        for lsn in window.lsns {
            if let Some(count) = self.owners.get_mut(&lsn) {
                *count -= 1;
                if *count == 0 {
                    self.owners.remove(&lsn);
                    released.push(lsn);
                }
            }
        }
        for lsn in released {
            self.closed.insert(lsn, &self.owners);
        }
    }

    /// Record that window `ticket` owns `lsn`.
    fn own(&mut self, ticket: u64, lsn: u64) {
        self.note(lsn);
        let Some(window) = self.open.get_mut(&ticket) else {
            return;
        };
        if !window.lsns.contains(&lsn) {
            window.lsns.push(lsn);
            *self.owners.entry(lsn).or_insert(0) += 1;
        }
    }

    /// Why `lsn` is claimed: a live window owns it, or its last owner
    /// closed. `None` when it is free.
    fn claim(&self, lsn: u64) -> Option<ResendRefusal> {
        if self.owners.contains_key(&lsn) {
            Some(ResendRefusal::Owned)
        } else if self.closed.contains(lsn) {
            Some(ResendRefusal::Closed)
        } else {
            None
        }
    }

    /// Mark a window held. Returns its horizon and age.
    fn mark_held(&mut self, ticket: u64) -> Option<(u64, Duration)> {
        let window = self.open.get_mut(&ticket)?;
        if !window.held {
            window.held = true;
            self.held += 1;
        }
        Some((window.horizon, window.opened_at.elapsed()))
    }

    /// The oldest window that is not held.
    fn oldest_unheld(&self) -> Option<&OpenWindow> {
        self.open.values().find(|window| !window.held)
    }

    fn note(&mut self, lsn: u64) {
        self.max_noted = self.max_noted.max(lsn);
    }

    fn floor(&mut self) -> u64 {
        let computed = match self.horizons.first_key_value() {
            Some((&horizon, _)) => horizon.saturating_sub(1).min(self.max_noted),
            None => self.max_noted,
        };
        self.published = self.published.max(computed);
        // A closed LSN at or below the floor is refused by the floor itself.
        self.closed.prune_through(self.published);
        self.published
    }
}

/// Why [`OutcomeFloor::open_existing`] refused to send a record again.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResendRefusal {
    /// The floor passed the record: its outcome is final.
    BelowFloor,
    /// A live or held window owns the record and carries it to its outcome.
    Owned,
    /// The record's last owner closed: its outcome is final.
    Closed,
}

/// The oldest window that holds the floor, and how long it has held it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StuckFloor {
    /// The current floor.
    pub floor: Lsn,
    /// The oldest open window's horizon: the floor stays below it.
    pub horizon: Lsn,
    /// How long the oldest open window has been open.
    pub open_for: Duration,
    /// Number of open windows that are not held.
    pub open_windows: usize,
}

impl OutcomeFloor {
    /// An empty registry. Its floor starts at zero.
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    fn lock(&self) -> MutexGuard<'_, Windows> {
        self.windows.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// Open a window before the write mints its LSN.
    #[track_caller]
    pub fn open_write(self: &Arc<Self>) -> WriteWindow {
        let ticket = {
            let mut windows = self.lock();
            let horizon = windows.max_noted.saturating_add(1);
            windows.open(horizon)
        };
        WriteWindow::new(Arc::clone(self), ticket)
    }

    /// Open a window for a request that carries `lsn` as it enters the
    /// dispatcher.
    #[track_caller]
    pub fn open_dispatched(self: &Arc<Self>, lsn: Lsn) -> WriteWindow {
        let ticket = {
            let mut windows = self.lock();
            if lsn.as_u64() <= windows.published {
                warn!(
                    lsn = lsn.as_u64(),
                    floor = windows.published,
                    "a record reached the dispatcher after the outcome floor passed it; \
                     it was minted outside a write window"
                );
            }
            let ticket = windows.open(lsn.as_u64());
            windows.own(ticket, lsn.as_u64());
            ticket
        };
        WriteWindow::new(Arc::clone(self), ticket)
    }

    /// Open a window for an existing record at `lsn` that is sent to a core
    /// again. Refused, with the reason, when the record must not be sent:
    ///
    /// - the floor passed `lsn`, so its outcome is final;
    /// - a live or held window owns it, and carries it to its outcome;
    /// - a window that owned it closed, so its outcome is final.
    #[track_caller]
    pub fn open_existing(self: &Arc<Self>, lsn: Lsn) -> Result<WriteWindow, ResendRefusal> {
        let ticket = {
            let mut windows = self.lock();
            if lsn.as_u64() <= windows.floor() {
                return Err(ResendRefusal::BelowFloor);
            }
            if let Some(refusal) = windows.claim(lsn.as_u64()) {
                return Err(refusal);
            }
            let ticket = windows.open(lsn.as_u64());
            windows.own(ticket, lsn.as_u64());
            ticket
        };
        Ok(WriteWindow::new(Arc::clone(self), ticket))
    }

    /// The current floor. Never lower than a value returned before.
    pub fn floor(&self) -> Lsn {
        Lsn::new(self.lock().floor())
    }

    /// The highest LSN any window noted: every record a write window minted
    /// so far is at or below it.
    pub fn max_noted(&self) -> Lsn {
        Lsn::new(self.lock().max_noted)
    }

    /// Windows dropped without a settle or a hold since the process started.
    pub fn leaked_windows(&self) -> u64 {
        self.leaked.load(Ordering::Relaxed)
    }

    /// Windows held until restart. The floor stays below each by design.
    pub fn held_windows(&self) -> usize {
        self.lock().held
    }

    /// The oldest open window that is not held, when it has held the floor
    /// for longer than `bound`. A held window is expected to stay open, so
    /// it never makes the floor stuck.
    pub fn stuck(&self, bound: Duration) -> Option<StuckFloor> {
        let mut windows = self.lock();
        let floor = windows.floor();
        let open_windows = windows.open.len() - windows.held;
        let oldest = windows.oldest_unheld()?;
        let open_for = oldest.opened_at.elapsed();
        (open_for > bound).then_some(StuckFloor {
            floor: Lsn::new(floor),
            horizon: Lsn::new(oldest.horizon),
            open_for,
            open_windows,
        })
    }

    /// How long the oldest open window that is not held has been open, or
    /// zero when none is.
    pub fn oldest_open_for(&self) -> Duration {
        self.lock()
            .oldest_unheld()
            .map_or(Duration::ZERO, |oldest| oldest.opened_at.elapsed())
    }

    fn close(&self, ticket: u64) {
        self.lock().close(ticket);
        self.closed.notify_waiters();
    }

    /// Wait until the floor reaches `target`: every record minted at or below
    /// it has a final outcome. Returns `false` when `deadline` passes first,
    /// for example behind a window held until restart.
    pub async fn await_floor(&self, target: Lsn, deadline: tokio::time::Instant) -> bool {
        loop {
            let notified = self.closed.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.floor() >= target {
                return true;
            }
            if tokio::time::timeout_at(deadline, notified).await.is_err() {
                return self.floor() >= target;
            }
        }
    }

    /// Count a leaked window and report it, naming the site that opened it.
    /// The window stays open.
    fn leak(&self, ticket: u64, opened_by: &std::panic::Location<'static>) {
        self.leaked.fetch_add(1, Ordering::Relaxed);
        let (horizon, open_for) = self
            .lock()
            .open
            .get(&ticket)
            .map_or((0, Duration::ZERO), |window| {
                (window.horizon, window.opened_at.elapsed())
            });
        error!(
            ticket,
            horizon,
            open_for_ms = u64::try_from(open_for.as_millis()).unwrap_or(u64::MAX),
            opened_by = %opened_by,
            "a write window was dropped before its outcome was final; the outcome \
             floor stays below it until restart"
        );
        crate::diag::write_window_leaked(ticket, horizon, open_for);
    }
}

/// One write's hold on the outcome floor. Settle it once the write's outcome
/// is final, or hold it when the record has no final outcome in this process.
/// Dropped without either, it leaks: it holds the floor until the process
/// exits, and the drop reports it.
#[derive(Debug)]
pub struct WriteWindow {
    owner: Arc<OutcomeFloor>,
    ticket: u64,
    closed: bool,
    /// The site that opened the window. A leak report names it.
    opened_by: &'static std::panic::Location<'static>,
}

impl WriteWindow {
    #[track_caller]
    fn new(owner: Arc<OutcomeFloor>, ticket: u64) -> Self {
        Self {
            owner,
            ticket,
            closed: false,
            opened_by: std::panic::Location::caller(),
        }
    }

    /// Record an LSN this window minted. Call it before the window settles.
    pub fn note_minted(&self, lsn: Lsn) {
        self.owner.lock().note(lsn.as_u64());
    }

    /// Record that this window owns the record at `lsn`. Call it when the
    /// record is appended.
    pub fn own(&self, lsn: Lsn) {
        self.owner.lock().own(self.ticket, lsn.as_u64());
    }

    /// Close the window: the write's outcome is final.
    pub fn settle(mut self) {
        self.closed = true;
        self.owner.close(self.ticket);
    }

    /// Keep the window open until the process exits: the record has no final
    /// outcome here, and restart replay must reach it. Files a report naming
    /// the caller.
    #[track_caller]
    pub fn hold(mut self) {
        self.closed = true;
        let site = std::panic::Location::caller();
        let (horizon, open_for) = self
            .owner
            .lock()
            .mark_held(self.ticket)
            .unwrap_or((0, Duration::ZERO));
        warn!(
            ticket = self.ticket,
            horizon,
            site = %site,
            "a write window is held until restart; the outcome floor stays below it"
        );
        crate::diag::write_window_held(site, self.ticket, horizon, open_for);
    }
}

impl Drop for WriteWindow {
    fn drop(&mut self) {
        if !self.closed {
            self.owner.leak(self.ticket, self.opened_by);
        }
    }
}

#[cfg(test)]
#[path = "outcome_floor_tests.rs"]
mod tests;
