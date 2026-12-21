use super::*;

use crate::control::cluster::calvin::scheduler::driver::core::test_support::{
    build_test_scheduler, spawn_scheduler_loop,
};

/// Retiring a vShard drops its verdict sender. The scheduler then leaves
/// its loop. A closed receiver is always ready, so a loop that ignored the
/// close would spin and starve the runtime.
#[tokio::test]
async fn a_closed_verdict_channel_ends_the_loop() {
    let (scheduler, _dir) = build_test_scheduler(0);
    let registry = Arc::clone(&scheduler.registry);
    let running = spawn_scheduler_loop(scheduler);
    registry.unregister_verdict_signal_sender(0);
    assert!(running.exits_unprompted().await);
}
