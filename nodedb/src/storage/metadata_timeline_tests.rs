use object_store::memory::InMemory;

use super::*;

fn wal_key() -> nodedb_wal::crypto::WalEncryptionKey {
    nodedb_wal::crypto::WalEncryptionKey::from_bytes(&[0x21; 32]).unwrap()
}

#[tokio::test]
async fn a_chain_runs_from_the_root_to_the_timeline() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    for branch in [
        TimelineBranch {
            timeline: 3,
            parent: ROOT_TIMELINE,
            branch_index: 10,
        },
        TimelineBranch {
            timeline: 8,
            parent: 3,
            branch_index: 25,
        },
    ] {
        put_branch(&store, "p/", branch, "node-1", &wal_key())
            .await
            .unwrap();
    }
    let chain = resolve_chain(&store, "p/", 8, &wal_key()).await.unwrap();
    assert_eq!(
        chain,
        [
            TimelineSpan {
                timeline: 8,
                through: None
            },
            TimelineSpan {
                timeline: 3,
                through: Some(25)
            },
            TimelineSpan {
                timeline: 0,
                through: Some(10)
            },
        ]
    );
    assert!(chain[0].holds(26));
    assert!(chain[1].holds(25) && !chain[1].holds(26));
    assert!(chain[2].holds(10) && !chain[2].holds(11));

    assert_eq!(
        resolve_chain(&store, "p/", ROOT_TIMELINE, &wal_key())
            .await
            .unwrap(),
        [TimelineSpan {
            timeline: 0,
            through: None
        }]
    );
    assert!(
        resolve_chain(&store, "p/", 99, &wal_key()).await.is_err(),
        "a timeline with no descriptor has no chain"
    );
}

#[test]
fn node_restore_timelines_never_meet_a_generation() {
    let timeline = mint_node_restore_timeline().unwrap();
    assert_ne!(timeline & NODE_RESTORE_BIT, 0);
    assert_eq!(cluster_restore_timeline(5), 5);
}
