use super::{IlpDropCause, classify};
use crate::diag::IlpFlushOutcome;

#[test]
fn empty_batch_is_reported_as_no_accepted_line_lost() {
    assert_eq!(classify(0, false), IlpFlushOutcome::NothingBuffered);
    // A failed flush cannot be reported for a batch that had nothing to
    // flush, so the flag must not be able to manufacture a loss.
    assert_eq!(classify(0, true), IlpFlushOutcome::NothingBuffered);
}

#[test]
fn buffered_lines_separate_recovered_from_lost() {
    assert_eq!(classify(3, false), IlpFlushOutcome::Recovered);
    assert_eq!(classify(3, true), IlpFlushOutcome::Lost);
}

#[test]
fn each_cause_keeps_its_own_client_visible_detail() {
    assert_eq!(
        IlpDropCause::InvalidUtf8.client_detail(),
        "ILP payload is not valid UTF-8"
    );
    assert_eq!(
        IlpDropCause::LineReadFailed.client_detail(),
        "ILP line rejected"
    );
    assert_ne!(
        IlpDropCause::InvalidUtf8.client_detail(),
        IlpDropCause::LineReadFailed.client_detail()
    );
}
