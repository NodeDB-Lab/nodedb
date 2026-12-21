use super::*;

#[test]
fn a_registered_scheduler_lags_until_it_reports() {
    let registry = CaughtUpRegistry::default();
    let first = registry.register(3);
    let second = registry.register(1);
    assert_eq!(registry.lagging(), vec![1, 3]);

    second.mark_caught_up();
    assert!(second.is_caught_up());
    assert_eq!(registry.lagging(), vec![3]);

    first.mark_caught_up();
    assert!(registry.lagging().is_empty());
}

#[test]
fn a_lagging_scheduler_reports_its_highest_watermark() {
    let registry = CaughtUpRegistry::default();
    let handle = registry.register(4);
    assert_eq!(
        registry.lagging_schedulers(),
        vec![LaggingScheduler {
            vshard_id: 4,
            watermark: None,
        }]
    );

    handle.report_watermark(0);
    handle.report_watermark(7);
    handle.report_watermark(3);
    assert_eq!(registry.lagging_schedulers()[0].watermark, Some(7));

    handle.mark_caught_up();
    assert!(registry.lagging_schedulers().is_empty());
}

#[test]
fn a_dropped_scheduler_leaves_the_registry() {
    let registry = CaughtUpRegistry::default();
    let handle = registry.register(5);
    assert_eq!(registry.lagging(), vec![5]);
    drop(handle);
    assert!(registry.lagging().is_empty());
}

#[test]
fn a_predecessor_drop_keeps_its_successor_entry() {
    let registry = CaughtUpRegistry::default();
    let predecessor = registry.register(7);
    let successor = registry.register(7);
    drop(predecessor);
    assert_eq!(registry.lagging(), vec![7], "the successor still lags");
    successor.mark_caught_up();
    assert!(registry.lagging().is_empty());
}
