use super::*;

#[test]
fn a_moving_count_keeps_the_step_alive_and_installed_ends_it() {
    let mut stall = Stall::new();
    let running = |replayed| TextRebuildProgress::Running { replayed };
    assert!(
        !stall
            .installed_or_check(running(0), "w", "n")
            .expect("first")
    );
    stall.moved_at = Instant::now() - STALL_LIMIT;
    assert!(
        !stall
            .installed_or_check(running(5), "w", "n")
            .expect("moved"),
        "a moved count resets the stall clock"
    );
    stall.moved_at = Instant::now() - STALL_LIMIT;
    let stuck = stall
        .installed_or_check(running(5), "w", "n")
        .expect_err("a still count past the limit fails");
    assert_eq!(stuck.sqlstate, "57014");
    assert!(
        stall
            .installed_or_check(TextRebuildProgress::Installed { replayed: 5 }, "w", "n")
            .expect("installed")
    );
}
