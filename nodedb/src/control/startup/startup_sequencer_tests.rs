use super::*;
use std::time::Duration;

// ── Helpers ─────────────────────────────────────────────────────────────

fn make() -> (StartupSequencer, Arc<StartupGate>) {
    StartupSequencer::new()
}

// ── 1. Phase ordering ───────────────────────────────────────────────────

/// Register gates across three consecutive phases plus a sentinel gate
/// at the next phase to stop the chain, fire them in order, and assert
/// that `current_phase()` advances in lock-step.
///
/// Without the sentinel gate the sequencer would advance all the way to
/// `Serving` after the last registered gate fires, because no
/// pending gates block the remaining phases. The sentinel makes the
/// stopping point explicit and deterministic.
#[tokio::test]
async fn phase_ordering_fires_in_lock_step() {
    let (seq, gate) = make();

    let g1 = seq.register_gate(StartupPhase::WalRecovery, "wal");
    let g2 = seq.register_gate(StartupPhase::ClusterCatalogOpen, "catalog");
    let g3 = seq.register_gate(StartupPhase::RaftMetadataReplay, "raft");
    // Sentinel: blocks SchemaCacheWarmup so the sequencer stops at
    // RaftMetadataReplay after g3 fires.
    let sentinel = seq.register_gate(StartupPhase::SchemaCacheWarmup, "sentinel");

    // Sequencer is still at Boot because gates are pending.
    assert_eq!(gate.current_phase(), StartupPhase::Boot);

    g1.fire();
    // WalRecovery gate fired; sequencer should advance to WalRecovery
    // then stop at ClusterCatalogOpen (gate pending).
    assert_eq!(gate.current_phase(), StartupPhase::WalRecovery);

    g2.fire();
    // `DataPlaneReplay` has no gate here, so the sequencer passes it and
    // stops before `RaftMetadataReplay`, whose gate is pending.
    assert_eq!(gate.current_phase(), StartupPhase::DataPlaneReplay);

    g3.fire();
    // After g3 fires, sequencer advances to RaftMetadataReplay and then
    // would continue — but the sentinel gate blocks SchemaCacheWarmup, so
    // it stops at RaftMetadataReplay.
    assert_eq!(gate.current_phase(), StartupPhase::RaftMetadataReplay);

    // Clean up: fire the sentinel so its Drop doesn't trigger auto-fail.
    sentinel.fire();
}

// ── 2. Failure propagation ───────────────────────────────────────────────

/// Two concurrent waiters on GatewayEnable should both wake with an
/// error when `fail()` is called.
#[tokio::test]
async fn failure_wakes_all_waiters() {
    let (seq, gate) = make();

    let g1 = gate.clone();
    let g2 = gate.clone();

    let h1 = tokio::spawn(async move { g1.await_phase(StartupPhase::GatewayEnable).await });
    let h2 = tokio::spawn(async move { g2.await_phase(StartupPhase::GatewayEnable).await });

    // Give tasks time to start waiting.
    tokio::time::sleep(Duration::from_millis(5)).await;

    seq.fail(StartupError::SubsystemFailed {
        phase: StartupPhase::Boot,
        subsystem: "test".into(),
        reason: "intentional test failure".into(),
    });

    let r1 = tokio::time::timeout(Duration::from_millis(100), h1)
        .await
        .expect("waiter 1 timed out")
        .expect("task panicked");
    let r2 = tokio::time::timeout(Duration::from_millis(100), h2)
        .await
        .expect("waiter 2 timed out")
        .expect("task panicked");

    assert!(r1.is_err(), "waiter 1 should have received an error");
    assert!(r2.is_err(), "waiter 2 should have received an error");

    // Both errors should be identical (same Arc contents).
    let e1 = r1.unwrap_err();
    let e2 = r2.unwrap_err();
    assert_eq!(e1.to_string(), e2.to_string());
}

// ── 3. Idempotent double-fire ────────────────────────────────────────────

/// Firing the same gate twice must not panic, double-advance, or
/// produce any error.
#[test]
fn idempotent_double_fire() {
    let (seq, gate) = make();
    let g = seq.register_gate(StartupPhase::WalRecovery, "wal");

    g.fire();
    let phase_after_first = gate.current_phase();

    // Second fire — must be a no-op.
    g.fire();
    assert_eq!(
        gate.current_phase(),
        phase_after_first,
        "double-fire must not advance the phase again"
    );
}

// ── 4. Late registration ─────────────────────────────────────────────────

/// A gate registered for a phase the sequencer has already passed
/// should be considered immediately fired. Calling `fire()` on it is a
/// no-op; dropping it without firing must NOT trigger auto-fail.
///
/// A sentinel gate at `ClusterCatalogOpen` ensures the sequencer stops
/// at `WalRecovery` after `g` fires, so the assertion is deterministic.
#[test]
fn late_registration_is_pre_fired() {
    let (seq, gate) = make();

    let g = seq.register_gate(StartupPhase::WalRecovery, "wal");
    // Sentinel stops the sequencer at WalRecovery after g fires.
    let sentinel = seq.register_gate(StartupPhase::ClusterCatalogOpen, "sentinel");

    // Register and fire a gate for WalRecovery so the sequencer advances.
    g.fire();
    assert_eq!(gate.current_phase(), StartupPhase::WalRecovery);

    // Now register a gate for Boot — already passed.
    let late_gate = seq.register_gate(StartupPhase::Boot, "boot-late");

    // Drop without firing — must NOT trigger auto-fail.
    drop(late_gate);

    // Sequencer must remain healthy.
    assert!(
        gate.is_failed().is_none(),
        "late gate drop should not fail the sequencer"
    );

    // Clean up sentinel.
    sentinel.fire();
}

// ── 5. Drop-without-fire auto-fail ───────────────────────────────────────

/// Dropping a ReadyGate without firing it should automatically
/// transition the sequencer to Failed with a descriptive error.
#[tokio::test]
async fn drop_without_fire_triggers_auto_fail() {
    let (seq, gate) = make();

    // Register a gate but never fire it.
    let g = seq.register_gate(StartupPhase::WalRecovery, "wal-never-fires");
    drop(g);

    // Sequencer must be in Failed state.
    let err = gate.is_failed().expect("sequencer should have failed");
    assert!(
        err.to_string().contains("wal-never-fires"),
        "error message must name the dropped subsystem: {err}"
    );
    assert!(
        matches!(*err, StartupError::GateDroppedWithoutFire { .. }),
        "wrong error variant: {err:?}"
    );

    // await_phase must return Err immediately.
    let result = tokio::time::timeout(
        Duration::from_millis(10),
        gate.await_phase(StartupPhase::GatewayEnable),
    )
    .await
    .expect("await_phase should not block after failure");
    assert!(
        result.is_err(),
        "await_phase should return Err after failure"
    );
}

// ── 6. Matchstick: StartupPhase::next() is exhaustive ───────────────────

/// Every non-terminal phase must return `Some(_)` from `next()`, and
/// the chain must terminate exactly at `Serving`. If a new
/// variant is added without a branch in `next()`, the compiler rejects
/// the match — catching the omission at compile time.
#[test]
fn phase_next_chain_is_exhaustive_and_monotonic() {
    // Walk the full chain and assert monotonic ordering.
    let mut prev = StartupPhase::Boot;
    let mut cur = StartupPhase::Boot;
    let mut count = 0;
    while let Some(next) = cur.next() {
        if next == StartupPhase::Failed {
            break;
        }
        assert!(next > prev, "next() is not monotonic: {prev:?} -> {next:?}");
        prev = cur;
        cur = next;
        count += 1;
        assert!(count < 64, "phase chain appears infinite");
    }
    assert_eq!(
        cur,
        StartupPhase::Serving,
        "chain must terminate at Serving"
    );

    // Exhaustive match — compile error if a variant is added without
    // being handled here.
    let _: Option<StartupPhase> = match StartupPhase::Boot {
        StartupPhase::Boot => StartupPhase::Boot.next(),
        StartupPhase::WalRecovery => StartupPhase::WalRecovery.next(),
        StartupPhase::ClusterCatalogOpen => StartupPhase::ClusterCatalogOpen.next(),
        StartupPhase::DataPlaneReplay => StartupPhase::DataPlaneReplay.next(),
        StartupPhase::RaftMetadataReplay => StartupPhase::RaftMetadataReplay.next(),
        StartupPhase::SchemaCacheWarmup => StartupPhase::SchemaCacheWarmup.next(),
        StartupPhase::CatalogSanityCheck => StartupPhase::CatalogSanityCheck.next(),
        StartupPhase::DataGroupsReplay => StartupPhase::DataGroupsReplay.next(),
        StartupPhase::TransportBind => StartupPhase::TransportBind.next(),
        StartupPhase::WarmPeers => StartupPhase::WarmPeers.next(),
        StartupPhase::HealthLoopStart => StartupPhase::HealthLoopStart.next(),
        StartupPhase::GatewayEnable => StartupPhase::GatewayEnable.next(),
        StartupPhase::Serving => StartupPhase::Serving.next(),
        StartupPhase::Failed => StartupPhase::Failed.next(),
    };
}

// ── Bonus: multiple gates per phase ──────────────────────────────────────

/// Two gates registered for the same phase — sequencer must NOT
/// advance past Boot until both have fired. A sentinel gate blocks
/// the phase after WalRecovery so the final assertion is deterministic.
#[test]
fn two_gates_same_phase_require_both() {
    let (seq, gate) = make();

    let g1 = seq.register_gate(StartupPhase::WalRecovery, "wal-a");
    let g2 = seq.register_gate(StartupPhase::WalRecovery, "wal-b");
    // Sentinel blocks ClusterCatalogOpen so the sequencer stops at
    // WalRecovery after both WalRecovery gates fire.
    let sentinel = seq.register_gate(StartupPhase::ClusterCatalogOpen, "sentinel");

    // Only one fired — must not advance past Boot.
    g1.fire();
    assert_eq!(gate.current_phase(), StartupPhase::Boot);

    // Second fired — now advances to WalRecovery and stops at
    // ClusterCatalogOpen (sentinel pending).
    g2.fire();
    assert_eq!(gate.current_phase(), StartupPhase::WalRecovery);

    sentinel.fire();
}

// ── Bonus: no gates registered advances through unblocked phases ─────────

/// If no gates are registered for any phase, the sequencer should
/// remain at Boot (it only advances when gates fire).
#[test]
fn no_gates_stays_at_boot() {
    let (_seq, gate) = make();
    // No gates registered — sequencer stays at Boot (nothing fires it).
    assert_eq!(gate.current_phase(), StartupPhase::Boot);
}

// ── Bonus: fail() is idempotent ──────────────────────────────────────────

/// Two calls to `fail()` preserve the first error.
#[tokio::test]
async fn fail_is_idempotent() {
    let (seq, gate) = make();

    let err1 = StartupError::SubsystemFailed {
        phase: StartupPhase::Boot,
        subsystem: "first".into(),
        reason: "first error".into(),
    };
    let err2 = StartupError::SubsystemFailed {
        phase: StartupPhase::Boot,
        subsystem: "second".into(),
        reason: "second error".into(),
    };

    seq.fail(err1);
    seq.fail(err2);

    let stored = gate.is_failed().expect("should be failed");
    assert!(
        stored.to_string().contains("first"),
        "first error should be preserved: {stored}"
    );
}
