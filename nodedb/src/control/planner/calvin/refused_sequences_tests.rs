use nodedb_types::{DatabaseId, TenantId};

use super::*;
use crate::control::wal_replication::types::FrozenSequenceEffect;

fn drawn(values: &[i64]) -> RefusedSequences {
    RefusedSequences {
        database_id: DatabaseId::new(1),
        tenant_id: TenantId::new(7),
        effects: values
            .iter()
            .map(|value| FrozenSequenceEffect::Nextval {
                name: "s".into(),
                value: *value,
            })
            .collect(),
    }
}

#[tokio::test]
async fn a_collector_takes_every_recorded_result_in_order() {
    let ((), collected) = collecting(async {
        record(drawn(&[1]));
        record(drawn(&[]));
        record(drawn(&[2, 3]));
    })
    .await;
    assert_eq!(collected, Some(drawn(&[1, 2, 3])));
}

/// Inside a statement scope, the results reach that statement's session:
/// its `currval` is the last of them, in the txn's database and tenant.
#[tokio::test]
async fn a_statement_session_takes_the_results() {
    use std::sync::Arc;

    use crate::control::server::shared::session::SessionStore;
    use crate::control::server::shared::session::conn_scope::scoped;
    use crate::control::server::shared::session::read_scope::enter;

    let addr: std::net::SocketAddr = ([127, 0, 0, 1], 5001).into();
    let sessions = Arc::new(SessionStore::new());
    sessions.ensure_session(addr);
    scoped(async {
        let _scope = enter(&sessions, addr.into());
        record(drawn(&[4, 5]));
    })
    .await;
    let values = sessions.sequence_values(addr).expect("the session");
    assert_eq!(values.last(1, 7, "s"), Some(5));
    assert_eq!(values.last(2, 7, "s"), None, "another database holds none");
}

#[tokio::test]
async fn no_record_collects_nothing() {
    let ((), collected) = collecting(async {}).await;
    assert_eq!(collected, None);
    // Outside a collector and a statement, nothing holds a `currval`.
    record(drawn(&[1]));
}
