use nodedb_cluster::DescriptorKind;

use super::*;

fn end(name: &str) -> DrainEnd {
    (
        DescriptorId::new(0, 7, DescriptorKind::Collection, name),
        DrainOwner::Ddl,
    )
}

#[test]
fn one_drain_holds_one_entry() {
    let backlog = DrainEndBacklog::default();
    backlog.hold(end("a")).expect("open");
    backlog.hold(end("a")).expect("open");
    backlog.hold(end("b")).expect("open");
    assert_eq!(backlog.take().len(), 2);
    assert!(backlog.take().is_empty());
}

#[test]
fn a_closed_backlog_refuses_and_returns_the_end() {
    let backlog = DrainEndBacklog::default();
    backlog.hold(end("a")).expect("open");
    assert_eq!(backlog.close().len(), 1);
    assert_eq!(backlog.hold(end("b")), Err(end("b")));
    assert!(backlog.take().is_empty());
}

#[tokio::test]
async fn a_held_end_wakes_a_later_wait() {
    let backlog = DrainEndBacklog::default();
    backlog.hold(end("a")).expect("open");
    tokio::time::timeout(std::time::Duration::from_secs(5), backlog.woken())
        .await
        .expect("the wake is kept for the next wait");
}
