use super::*;

#[test]
fn progress_reporter_lifecycle() {
    let mut reporter = ProgressReporter::new(GraphAlgorithm::PageRank, 20, Some(1e-7), 1000);

    reporter.report_iteration(1, Some(0.5));
    reporter.report_iteration(2, Some(0.01));
    reporter.report_iteration(3, Some(1e-8));

    let snap = reporter.snapshot(3);
    assert!(snap.converged);
    assert_eq!(snap.algorithm, GraphAlgorithm::PageRank);
    assert_eq!(snap.max_iterations, 20);
    assert_eq!(snap.nodes_processed, 1000);

    reporter.finish();
}

#[test]
fn progress_non_iterative() {
    let reporter = ProgressReporter::new(GraphAlgorithm::Wcc, 1, None, 500);

    let snap = reporter.snapshot(1);
    assert!(!snap.converged); // no delta tracked
    assert!(snap.convergence_delta.is_none());

    reporter.finish();
}

#[test]
fn progress_not_converged() {
    let mut reporter = ProgressReporter::new(GraphAlgorithm::LabelPropagation, 10, None, 100);

    reporter.report_iteration(1, Some(50.0));
    let snap = reporter.snapshot(1);
    assert!(!snap.converged); // no tolerance set
}

#[test]
fn elapsed_increases() {
    let reporter = ProgressReporter::new(GraphAlgorithm::Sssp, 1, None, 10);
    std::thread::sleep(std::time::Duration::from_millis(5));
    assert!(reporter.elapsed_ms() >= 4);
}
