use super::*;
use crate::control::security::catalog::sequence_types::StoredSequence;
use crate::control::server::shared::session::conn_scope;

fn def(name: &str) -> StoredSequence {
    StoredSequence::new(4, 1, name.to_owned(), "alice".into())
}

#[tokio::test]
async fn miss_outside_materialization_is_none() {
    conn_scope::scoped(async {
        assert!(with_handle("4:1:orders_seq", |h| h.def.name.clone()).is_none());
    })
    .await;
}

#[tokio::test]
async fn materialize_then_reuse_the_same_handle() {
    conn_scope::scoped(async {
        let first = materialize_and_with(
            "4:1:orders_seq",
            || SequenceHandle::new(def("orders_seq"), None),
            |h| h.nextval().unwrap(),
        )
        .expect("connection scope is active");
        assert_eq!(first, 1);

        // A second materialize call reuses the existing handle rather
        // than resetting the counter — `make` must not run again.
        let second = materialize_and_with(
            "4:1:orders_seq",
            || panic!("must not re-materialize an existing handle"),
            |h| h.nextval().unwrap(),
        )
        .expect("connection scope is active");
        assert_eq!(second, 2);
    })
    .await;
}

#[tokio::test]
async fn clear_drops_every_handle() {
    conn_scope::scoped(async {
        materialize_and_with(
            "4:1:orders_seq",
            || SequenceHandle::new(def("orders_seq"), None),
            |_| (),
        );
        clear();
        assert!(with_handle("4:1:orders_seq", |h| h.def.name.clone()).is_none());
    })
    .await;
}

#[test]
fn outside_any_scope_is_inert() {
    assert!(with_handle("4:1:orders_seq", |h| h.def.name.clone()).is_none());
    clear();
}
