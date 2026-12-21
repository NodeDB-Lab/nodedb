use super::*;

fn empty_gate() -> AppliedGate {
    AppliedGate::new(NOT_YET_APPLIED_EPOCH, BTreeSet::new())
}

#[test]
fn per_position_skip_is_exact() {
    // A tail containing (5, 0) but NOT (5, 1): position 0 is applied,
    // position 1 is not — the whole epoch must NOT be skipped.
    let mut tail = BTreeSet::new();
    tail.insert((5u64, 0u32));
    let gate = AppliedGate::new(NOT_YET_APPLIED_EPOCH, tail);

    assert!(
        gate.is_applied(5, 0),
        "(5,0) is applied and must be skipped"
    );
    assert!(
        !gate.is_applied(5, 1),
        "(5,1) is NOT applied and must NOT be skipped — else a torn txn"
    );
}

#[test]
fn watermark_skips_at_or_below() {
    let gate = AppliedGate::new(4, BTreeSet::new());
    assert!(gate.is_applied(3, 9), "epoch below W is applied");
    assert!(gate.is_applied(4, 0), "epoch at W is applied");
    assert!(!gate.is_applied(5, 0), "epoch above W is not applied by W");
}

#[test]
fn sentinel_never_skips_by_watermark() {
    let gate = empty_gate();
    assert!(!gate.is_applied(0, 0), "sentinel W must not skip epoch 0");
}

#[test]
fn full_epoch_folds_and_prunes_tail() {
    let mut gate = empty_gate();
    // Epoch 0 has two positions on this vShard.
    gate.note_expected(0, 0, 2);
    assert_eq!(gate.mark_applied(0, 0), None, "1 of 2 applied — no advance");
    assert_eq!(gate.fully_applied_epoch(), NOT_YET_APPLIED_EPOCH);
    assert_eq!(gate.tail_len(), 1);

    // Second position completes the epoch: W folds to 0, tail is pruned.
    assert_eq!(gate.mark_applied(0, 1), Some(0), "2 of 2 applied — advance");
    assert_eq!(gate.fully_applied_epoch(), 0);
    assert_eq!(gate.tail_len(), 0, "folded epoch's tail entries are pruned");
}

#[test]
fn partial_epoch_does_not_advance() {
    let mut gate = empty_gate();
    gate.note_expected(3, 0, 3);
    gate.mark_applied(3, 0);
    gate.mark_applied(3, 2);
    assert_eq!(
        gate.fully_applied_epoch(),
        NOT_YET_APPLIED_EPOCH,
        "2 of 3 positions applied must not fold the epoch"
    );
    assert_eq!(gate.tail_len(), 2);
}

#[test]
fn advance_walks_contiguous_epochs_and_stops_at_gap() {
    let mut gate = empty_gate();
    // Epoch 0: 1 position; epoch 1: 1 position; epoch 2: 2 positions (only
    // one applied so far, so epoch 2 is incomplete).
    gate.note_expected(0, 0, 1);
    gate.note_expected(1, 0, 1);
    gate.note_expected(2, 0, 2);

    // Apply epoch 2's first position and epoch 1's — epoch 0 not yet applied,
    // so nothing folds (no contiguous prefix from the start).
    gate.mark_applied(2, 0);
    assert_eq!(gate.fully_applied_epoch(), NOT_YET_APPLIED_EPOCH);
    gate.mark_applied(1, 0);
    assert_eq!(gate.fully_applied_epoch(), NOT_YET_APPLIED_EPOCH);

    // Apply epoch 0: now 0 and 1 are complete and contiguous → W folds to 1,
    // but stops at epoch 2 (incomplete). Epoch 2's tail entry remains.
    assert_eq!(gate.mark_applied(0, 0), Some(1));
    assert_eq!(gate.fully_applied_epoch(), 1);
    assert_eq!(gate.tail_len(), 1, "only the incomplete epoch 2 remains");

    // Completing epoch 2 folds W to 2 and prunes.
    assert_eq!(gate.mark_applied(2, 1), Some(2));
    assert_eq!(gate.fully_applied_epoch(), 2);
    assert_eq!(gate.tail_len(), 0);
}

#[test]
fn watermark_skips_non_participating_epochs() {
    // This vShard participates in epochs 0 and 2 but NOT 1 (epoch 1's txns
    // touch other vShards, so it is never delivered here). The watermark must
    // advance over epoch 1 rather than stalling — otherwise the tail grows
    // without bound.
    let mut gate = empty_gate();
    gate.note_expected(0, 0, 1);
    gate.note_expected(2, 0, 1); // epoch 1 never noted — non-participating

    // Applying epoch 0 folds it and jumps over the non-participating epoch 1
    // up to (but not past) the not-yet-complete epoch 2.
    assert_eq!(gate.mark_applied(0, 0), Some(1));
    assert_eq!(
        gate.fully_applied_epoch(),
        1,
        "watermark jumps over non-participating epoch 1"
    );

    // Completing epoch 2 folds it too.
    assert_eq!(gate.mark_applied(2, 0), Some(2));
    assert_eq!(gate.fully_applied_epoch(), 2);
    assert_eq!(gate.tail_len(), 0, "no tail entries leak across the gap");
}

#[test]
fn watermark_does_not_advance_past_highest_delivered() {
    // With epoch 0 applied and delivered, the watermark must not run ahead of
    // the highest epoch actually delivered (a later epoch may still be
    // in-flight in the channel).
    let mut gate = empty_gate();
    gate.note_expected(0, 0, 1);
    assert_eq!(gate.mark_applied(0, 0), Some(0));
    assert_eq!(
        gate.fully_applied_epoch(),
        0,
        "watermark stops at the highest delivered epoch, not beyond"
    );
}

#[test]
fn recovered_prefix_folds_when_counts_are_learned() {
    // Simulate recovery: epoch 5 fully committed pre-crash (both positions
    // seeded in the tail from WAL markers), W sentinel (counts unknown).
    let mut tail = BTreeSet::new();
    tail.insert((5u64, 0u32));
    tail.insert((5u64, 1u32));
    let mut gate = AppliedGate::new(NOT_YET_APPLIED_EPOCH, tail);
    assert_eq!(gate.tail_len(), 2);

    // Re-fan-out delivers the count for epoch 5: both positions are already
    // applied, so learning the count folds epoch 5 into W and prunes it.
    gate.note_expected(5, 0, 2);
    assert_eq!(gate.advance(), Some(5));
    assert_eq!(gate.fully_applied_epoch(), 5);
    assert_eq!(gate.tail_len(), 0, "recovered prefix is reclaimed");
    assert!(gate.is_applied(5, 0));
    assert!(gate.is_applied(5, 1));
}

#[test]
fn recovered_epoch_with_missing_position_reprocesses_it() {
    // Epoch 7 has 2 positions but only (7,0) has a WAL marker: (7,1) was
    // in-flight (or dropped) at the crash. The tail must NOT skip (7,1).
    let mut tail = BTreeSet::new();
    tail.insert((7u64, 0u32));
    let mut gate = AppliedGate::new(NOT_YET_APPLIED_EPOCH, tail);

    gate.note_expected(7, 0, 2);
    assert!(gate.is_applied(7, 0), "committed position stays skipped");
    assert!(
        !gate.is_applied(7, 1),
        "in-flight position must be re-processed, not skipped"
    );
    // The epoch does not fold until (7,1) is applied on re-processing.
    assert_eq!(gate.advance(), None);
    assert_eq!(gate.fully_applied_epoch(), NOT_YET_APPLIED_EPOCH);

    assert_eq!(gate.mark_applied(7, 1), Some(7), "now the epoch folds");
    assert_eq!(gate.tail_len(), 0);
}

#[test]
fn unknown_count_epoch_folds_once_a_higher_epoch_is_seen() {
    // A batch encoded before the count field existed decodes with count 0.
    // Epoch 5 has two positions on this vShard, both delivered with count 0.
    let mut gate = empty_gate();
    gate.note_expected(5, 0, 0);
    gate.note_expected(5, 1, 0);

    // Applying both positions must NOT advance the watermark: with no count
    // and epoch 5 still the highest seen, more positions of 5 might arrive.
    assert_eq!(
        gate.mark_applied(5, 0),
        None,
        "unknown count, still highest"
    );
    assert_eq!(
        gate.mark_applied(5, 1),
        None,
        "both applied but count unknown"
    );
    assert_eq!(
        gate.fully_applied_epoch(),
        NOT_YET_APPLIED_EPOCH,
        "unknown-count epoch must not fold while it is the highest seen"
    );

    // A txn of epoch 6 arrives: delivery is epoch-ordered, so no further
    // position of epoch 5 can arrive. Epoch 5's delivered set is complete and
    // fully applied, so it folds — and all of its bookkeeping is reclaimed.
    gate.note_expected(6, 0, 0);
    assert_eq!(gate.advance(), Some(5), "seeing epoch 6 folds epoch 5");
    assert_eq!(gate.fully_applied_epoch(), 5);
    assert!(
        !gate.has_epoch_state(5),
        "folded epoch leaks no tail/expected/delivered entries"
    );
    assert_eq!(gate.tail_len(), 0, "epoch 5's tail positions are pruned");
}

#[test]
fn unknown_count_epoch_does_not_fold_with_unapplied_position() {
    // Epoch 5 delivers two positions with unknown count, but only one is
    // applied — the other is still in-flight.
    let mut gate = empty_gate();
    gate.note_expected(5, 0, 0);
    gate.note_expected(5, 1, 0);
    gate.mark_applied(5, 0);

    // Even after a higher epoch is seen, the epoch must NOT fold: one of its
    // delivered positions is unapplied and re-running is forbidden.
    gate.note_expected(6, 0, 0);
    assert_eq!(gate.advance(), None, "unapplied position blocks the fold");
    assert_eq!(
        gate.fully_applied_epoch(),
        NOT_YET_APPLIED_EPOCH,
        "watermark stays below an epoch with an unapplied delivered position"
    );

    assert!(gate.is_applied(5, 0), "applied position stays skipped");
    assert!(
        !gate.is_applied(5, 1),
        "unapplied position must be re-processed, not skipped"
    );
}

#[test]
fn known_count_epoch_still_folds_immediately() {
    // Regression: a post-migration epoch carries a real count (>= 1) and must
    // fold as soon as its expected positions are applied — with no need to
    // wait for a higher epoch.
    let mut gate = empty_gate();
    gate.note_expected(4, 0, 2);
    gate.note_expected(4, 1, 2);

    assert_eq!(gate.mark_applied(4, 0), None, "1 of 2 applied — no advance");
    assert_eq!(
        gate.mark_applied(4, 1),
        Some(4),
        "2 of 2 applied — folds immediately, no higher epoch required"
    );
    assert_eq!(gate.fully_applied_epoch(), 4);
    assert!(
        !gate.has_epoch_state(4),
        "folded epoch leaks no tail/expected/delivered entries"
    );
}
