// SPDX-License-Identifier: BUSL-1.1

//! Gate-based startup sequencer.
//!
//! [`StartupSequencer`] is the coordination hub for deterministic node
//! startup. Every subsystem that must complete before a phase transition
//! calls [`register_gate`] to obtain a [`ReadyGate`]; when it finishes its
//! work it calls [`ReadyGate::fire`]. The sequencer advances to the next
//! phase only when *all* registered gates for the current phase have fired.
//!
//! Observers — listeners, health checks, the SPSC bridge init path — hold
//! an [`Arc<StartupGate>`] and call [`StartupGate::await_phase`] to block
//! until a specific phase is reached. The gate is cancel-safe.
//!
//! On any subsystem failure (via [`ReadyGate::fail`] or an unfired drop),
//! the sequencer immediately transitions to `Failed` and every waiter wakes
//! with the stored [`StartupError`].
//!
//! [`register_gate`]: StartupSequencer::register_gate

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use tokio::sync::watch;

use super::error::StartupError;
use super::gate::{GateId, ReadyGate, SequencerSnapshot, StartupGate};
use super::phase::StartupPhase;

// ---------------------------------------------------------------------------
// SequencerState — internal, Mutex-protected
// ---------------------------------------------------------------------------

/// Mutable interior of the [`StartupSequencer`]. Held under a
/// `Mutex<SequencerState>` so gate fires from multiple subsystems
/// (potentially concurrent) are serialized.
///
/// All phase-advance logic lives here so it can be called from both
/// [`StartupSequencer`] and the gate drop impl without circular
/// dependencies.
pub struct SequencerState {
    /// Phase the sequencer is currently in.
    pub(super) current: StartupPhase,
    /// Set to `Some` on the first call to [`set_failed`], never cleared.
    pub(super) failed: Option<Arc<StartupError>>,
    /// Gates that must fire before the sequencer advances past their
    /// phase. Keyed by target phase. When all gates for `current` have
    /// fired, the entry is removed and `current` advances.
    pub(super) pending_gates: BTreeMap<StartupPhase, Vec<GateId>>,
    /// Metadata about every registered gate, keyed by `GateId`. Used to
    /// produce helpful error messages when a gate is dropped unfired.
    gate_meta: BTreeMap<GateId, GateMeta>,
    /// Monotonically increasing gate counter.
    pub(super) next_gate_id: u64,
}

/// Metadata stored for each registered gate. Fields are retained for
/// future observability (snapshots, health reports).
#[allow(dead_code)]
struct GateMeta {
    phase: StartupPhase,
    subsystem: String,
    fired: bool,
}

impl SequencerState {
    fn new() -> Self {
        Self {
            current: StartupPhase::Boot,
            failed: None,
            pending_gates: BTreeMap::new(),
            gate_meta: BTreeMap::new(),
            next_gate_id: 0,
        }
    }

    /// Register a new gate for `phase`. Returns the assigned [`GateId`].
    ///
    /// If the sequencer has already advanced past `phase`, the gate is
    /// considered immediately fired: no entry is added to
    /// `pending_gates`, and the caller's `ReadyGate::fire` becomes a
    /// no-op. This prevents late-registering subsystems from deadlocking
    /// the sequencer.
    pub(super) fn register(
        &mut self,
        phase: StartupPhase,
        subsystem: impl Into<String>,
    ) -> (GateId, bool /* already_passed */) {
        let id = GateId(self.next_gate_id);
        self.next_gate_id += 1;
        let subsystem = subsystem.into();

        // If the sequencer has already passed this phase (or failed),
        // mark the gate as pre-fired so the ReadyGate is a no-op.
        let already_passed = self.failed.is_some() || self.current > phase;
        if !already_passed {
            self.pending_gates.entry(phase).or_default().push(id);
        }
        self.gate_meta.insert(
            id,
            GateMeta {
                phase,
                subsystem,
                fired: already_passed,
            },
        );
        (id, already_passed)
    }

    /// Mark gate `id` as fired. If all gates for `phase` have now fired,
    /// advance `current` (possibly in a chain if subsequent phases have
    /// no pending gates either).
    pub(super) fn fire_gate(
        &mut self,
        id: GateId,
        phase: StartupPhase,
        tx: &Arc<watch::Sender<SequencerSnapshot>>,
    ) {
        // Ignore if already in a terminal state.
        if self.failed.is_some() {
            return;
        }

        // Mark meta as fired.
        if let Some(meta) = self.gate_meta.get_mut(&id) {
            meta.fired = true;
        }

        // Remove this gate from pending set for its phase.
        if let Some(gates) = self.pending_gates.get_mut(&phase) {
            gates.retain(|g| g != &id);
            if gates.is_empty() {
                self.pending_gates.remove(&phase);
            }
        }

        // Try to advance: while the next phase either (a) has no pending
        // gates or (b) is not the current+1, keep advancing.
        self.try_advance(tx);
    }

    /// Attempt to advance `current` as far as gates allow. Called after
    /// every `fire_gate` and after initial construction.
    fn try_advance(&mut self, tx: &Arc<watch::Sender<SequencerSnapshot>>) {
        loop {
            // If in a terminal state, stop.
            if self.failed.is_some() {
                return;
            }
            if self.current == StartupPhase::Serving {
                return;
            }
            let Some(next) = self.current.next() else {
                return;
            };
            if next == StartupPhase::Failed {
                return;
            }
            // Only advance if there are no pending gates blocking `next`.
            if self.pending_gates.contains_key(&next) {
                // Gates still pending for the next phase — wait.
                return;
            }
            // No gates registered (or all already fired) for `next`.
            // Check if `current` itself still has pending gates that must
            // fire first (gates registered for `current`). If they have
            // all fired (or none were registered), advance.
            if self.pending_gates.contains_key(&self.current) {
                // Gates still pending for the CURRENT phase.
                return;
            }
            self.current = next;
            tracing::info!(phase = ?next, "StartupSequencer phase advanced");
            tx.send_replace(SequencerSnapshot {
                phase: next,
                failed: None,
            });
        }
    }

    /// Transition to `Failed` with the given error. Idempotent: if
    /// already failed, the first error is preserved.
    pub(super) fn set_failed(
        &mut self,
        err: StartupError,
        tx: &Arc<watch::Sender<SequencerSnapshot>>,
    ) {
        if self.failed.is_some() {
            // Already failed — preserve the first error.
            return;
        }
        let err_arc = Arc::new(err);
        self.failed = Some(Arc::clone(&err_arc));
        tracing::error!(error = %err_arc, "StartupSequencer transitioned to Failed");
        tx.send_replace(SequencerSnapshot {
            phase: self.current,
            failed: Some(err_arc),
        });
    }
}

// ---------------------------------------------------------------------------
// StartupSequencer
// ---------------------------------------------------------------------------

/// Gate-based startup sequencer.
///
/// Construct with [`StartupSequencer::new`], which returns the sequencer
/// together with an [`Arc<StartupGate>`] suitable for sharing with any
/// observer. Register subsystem gates with [`register_gate`]; each
/// subsystem fires its gate when ready. The sequencer advances
/// automatically when all gates for a phase have fired.
///
/// [`register_gate`]: StartupSequencer::register_gate
pub struct StartupSequencer {
    state: Arc<Mutex<SequencerState>>,
    phase_tx: Arc<watch::Sender<SequencerSnapshot>>,
}

impl StartupSequencer {
    /// Create a new sequencer at `StartupPhase::Boot`.
    ///
    /// Returns the sequencer and a shared [`StartupGate`] handle.
    /// Clone the gate freely — all clones observe the same channel.
    pub fn new() -> (Self, Arc<StartupGate>) {
        let (tx, rx) = watch::channel(SequencerSnapshot {
            phase: StartupPhase::Boot,
            failed: None,
        });
        let phase_tx = Arc::new(tx);
        let state = Arc::new(Mutex::new(SequencerState::new()));
        let gate = Arc::new(StartupGate::new(rx));
        let sequencer = Self { state, phase_tx };
        (sequencer, gate)
    }

    /// Register a gate that must fire before the sequencer can advance
    /// past `required_at`.
    ///
    /// If the sequencer has already advanced past `required_at` (e.g.
    /// a late-registering subsystem), the returned `ReadyGate` is
    /// pre-fired: calling `fire()` on it is a no-op and drop does not
    /// trigger auto-fail.
    ///
    /// # Arguments
    ///
    /// - `required_at` — the phase this gate blocks. The sequencer will
    ///   not leave this phase until the gate fires (or fails).
    /// - `subsystem` — human-readable name used in error messages and
    ///   logs (e.g. `"raft"`, `"catalog-hydration"`).
    pub fn register_gate(
        &self,
        required_at: StartupPhase,
        subsystem: impl Into<String>,
    ) -> ReadyGate {
        let subsystem: String = subsystem.into();
        let mut state = lock_state(&self.state);
        let (id, already_passed) = state.register(required_at, subsystem.clone());

        ReadyGate {
            id,
            phase: required_at,
            subsystem,
            sequencer: Arc::downgrade(&self.state),
            fired: std::sync::atomic::AtomicBool::new(already_passed),
            phase_tx: Arc::clone(&self.phase_tx),
        }
    }

    /// Immediately transition the sequencer to `Failed` with the given
    /// error. Useful when the startup driver detects an error outside of
    /// any registered gate (e.g. a fatal config parse error before any
    /// subsystem has been registered).
    ///
    /// Idempotent: the first call wins; subsequent calls are no-ops.
    pub fn fail(&self, err: StartupError) {
        let mut state = lock_state(&self.state);
        state.set_failed(err, &self.phase_tx);
    }

    /// Lightweight snapshot of the current sequencer state.
    pub fn current(&self) -> SequencerSnapshot {
        self.phase_tx.borrow().clone()
    }
}

impl Default for StartupSequencer {
    fn default() -> Self {
        let (s, _) = Self::new();
        s
    }
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

fn lock_state(mu: &Mutex<SequencerState>) -> std::sync::MutexGuard<'_, SequencerState> {
    match mu.lock() {
        Ok(g) => g,
        Err(poisoned) => {
            tracing::error!(
                "StartupSequencer state mutex poisoned — recovering guard. \
                 A previous holder panicked; this is a bug."
            );
            poisoned.into_inner()
        }
    }
}

// ---------------------------------------------------------------------------
// Unit tests
// ---------------------------------------------------------------------------

#[cfg(test)]
#[path = "startup_sequencer_tests.rs"]
mod tests;
