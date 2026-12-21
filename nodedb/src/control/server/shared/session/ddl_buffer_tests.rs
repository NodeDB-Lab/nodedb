use super::super::conn_scope;
use super::*;

fn sample_entry(name: &str) -> CatalogEntry {
    CatalogEntry::DeleteSequence {
        database_id: 0,
        tenant_id: 1,
        name: name.to_string(),
        target_descriptor_version: 0,
        target_hlc: nodedb_types::Hlc::ZERO,
    }
}

/// A buffered tombstone and copy-up hide their source rows from the
/// clone they name, and from no other collection.
#[tokio::test]
async fn buffered_clone_entries_hide_their_source_rows() {
    conn_scope::scoped(async {
        activate();
        assert!(try_buffer(CatalogEntry::PutCloneTombstone {
            database_id: 0,
            tenant_id: 1,
            collection: "docs".into(),
            source_surrogate: 7,
        }));
        assert!(try_buffer(CatalogEntry::PutCloneCopyup {
            database_id: 0,
            tenant_id: 1,
            collection: "docs".into(),
            source_surrogate: 8,
            target_surrogate: 80,
        }));
        assert!(try_buffer(CatalogEntry::PutKvCloneTombstone {
            database_id: 0,
            tenant_id: 1,
            collection: "cache".into(),
            kv_key: "k1".into(),
        }));
        let docs = buffered_clone_suppressions("docs");
        assert_eq!(
            docs.surrogates,
            [7, 8]
                .into_iter()
                .collect::<std::collections::HashSet<u32>>()
        );
        assert!(docs.kv_keys.is_empty());
        let cache = buffered_clone_suppressions("cache");
        assert!(cache.surrogates.is_empty());
        assert_eq!(
            cache.kv_keys,
            ["k1".to_string()]
                .into_iter()
                .collect::<std::collections::HashSet<String>>()
        );
    })
    .await;
    assert!(buffered_clone_suppressions("docs").surrogates.is_empty());
}

#[tokio::test]
async fn inactive_buffer_does_not_capture() {
    conn_scope::scoped(async {
        assert!(!try_buffer(sample_entry("one")));
        assert!(!is_active());
    })
    .await;
}

#[tokio::test]
async fn active_buffer_captures() {
    conn_scope::scoped(async {
        activate();
        assert!(is_active());
        assert!(try_buffer(sample_entry("one")));
        assert!(try_buffer(sample_entry("two")));
        assert_eq!(buffer_len(), 2);
        let buf = take().expect("buffer active");
        assert_eq!(buf.len(), 2);
        assert!(matches!(
            &buf[0].entry,
            CatalogEntry::DeleteSequence { name, .. } if name == "one"
        ));
        assert!(matches!(
            &buf[1].entry,
            CatalogEntry::DeleteSequence { name, .. } if name == "two"
        ));
        assert!(!is_active());
    })
    .await;
}

#[tokio::test]
async fn a_deferred_effect_rides_the_last_entry_and_a_truncate_drops_it() {
    use super::super::ddl_effect::DeferredDdlEffect;
    let drop = |name: &str| DeferredDdlEffect::SortedIndexDrop {
        tenant_id: crate::types::TenantId::new(1),
        database_id: crate::types::DatabaseId::DEFAULT,
        collection: "scores".into(),
        index_name: name.into(),
    };
    conn_scope::scoped(async {
        activate();
        assert!(
            !defer_effect(drop("none")),
            "an empty buffer takes no effect"
        );
        try_buffer(sample_entry("one"));
        assert!(defer_effect(drop("kept")));
        try_buffer(sample_entry("two"));
        assert!(defer_effect(drop("dropped")));
        truncate(1);
        let effects = drain_effects();
        assert_eq!(effects.len(), 1);
        assert!(matches!(
            &effects[0],
            DeferredDdlEffect::SortedIndexDrop { index_name, .. } if index_name == "kept"
        ));
        assert!(drain_effects().is_empty(), "draining removes them");
        assert_eq!(buffer_len(), 1, "the entries stay");
    })
    .await;
}

#[tokio::test]
async fn discard_clears_buffer() {
    conn_scope::scoped(async {
        activate();
        try_buffer(sample_entry("one"));
        discard();
        assert!(!is_active());
        assert!(take().is_none());
    })
    .await;
}

#[tokio::test]
async fn take_on_inactive_returns_none() {
    conn_scope::scoped(async {
        assert!(take().is_none());
    })
    .await;
}

#[test]
fn outside_any_scope_is_inert() {
    assert!(!is_active());
    assert!(!try_buffer(sample_entry("one")));
    assert!(take().is_none());
    assert_eq!(buffer_len(), 0);
    discard();
}

/// The buffer must survive a worker-thread hop mid-transaction: this is the
/// exact failure a thread-local had, where post-`BEGIN` statements polled on
/// another worker proposed DDL immediately instead of buffering it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn buffer_survives_worker_thread_migration() {
    conn_scope::scoped(async {
        activate();
        assert!(try_buffer(sample_entry("one")));
        for _ in 0..64 {
            tokio::task::yield_now().await;
        }
        assert!(is_active());
        assert!(try_buffer(sample_entry("two")));
        let buf = take().expect("buffer survives the hop");
        assert_eq!(buf.len(), 2);
    })
    .await;
}
