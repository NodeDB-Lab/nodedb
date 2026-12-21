use super::*;
use crate::types::TenantId;

/// Verdicts the state machine reached must never be re-wrapped as
/// transport failures; machinery failures may be.
#[test]
fn only_machinery_failures_are_unclassified() {
    assert!(!is_unclassified_failure(&Error::RejectedConstraint {
        collection: "docs".to_owned(),
        constraint: "unique".to_owned(),
        detail: "duplicate key value 'dup'".to_owned(),
    }));
    assert!(!is_unclassified_failure(&Error::RejectedAuthz {
        tenant_id: TenantId::new(1),
        resource: "docs".to_owned(),
    }));
    assert!(is_unclassified_failure(&Error::Internal {
        detail: "apply error".to_owned(),
    }));
}

/// A client-caused CRDT error is a verdict. A Loro fault is machinery.
#[test]
fn a_crdt_error_is_unclassified_only_when_it_is_a_server_fault() {
    assert!(!is_unclassified_failure(&Error::Crdt(
        nodedb_crdt::CrdtError::RowAbsentAtVersion {
            collection: "notes".to_owned(),
            row_id: "doc".to_owned(),
        }
    )));
    assert!(is_unclassified_failure(&Error::Crdt(
        nodedb_crdt::CrdtError::Loro("encode".to_owned())
    )));
}
