use std::collections::HashMap;
use std::sync::Mutex;

use nodedb_cluster::rpc_codec::log_entry_digest;

use super::*;

const GROUP: u64 = 4;

/// A group whose log and commit index the test sets.
#[derive(Default)]
struct FakeRaft {
    log: Mutex<Vec<Vec<u8>>>,
    /// Entries a new leader placed over what was proposed, by index.
    overwritten: HashMap<u64, Vec<u8>>,
    refuse_at: Option<usize>,
    commit_stalls: bool,
}

#[async_trait::async_trait]
impl MirrorRaft for FakeRaft {
    async fn propose(
        &self,
        _vshard: u32,
        data: Vec<u8>,
        _deadline: Instant,
    ) -> crate::Result<ProposedAt> {
        let mut log = self.log.lock().expect("log");
        if self.refuse_at == Some(log.len()) {
            return Err(crate::Error::Dispatch {
                detail: "no leader".to_string(),
            });
        }
        log.push(data);
        Ok(ProposedAt {
            group_id: GROUP,
            log_index: log.len() as u64,
        })
    }

    async fn probe(
        &self,
        _group: u64,
        items: Vec<LogProbeItem>,
    ) -> crate::Result<LogProbeResponse> {
        let log = self.log.lock().expect("log");
        let held = |index: u64| {
            self.overwritten
                .get(&index)
                .or_else(|| log.get(index as usize - 1))
                .map(|data| log_entry_digest(data))
        };
        let mismatch = items
            .iter()
            .find(|item| held(item.index) != Some(item.digest))
            .map(|item| item.index);
        Ok(LogProbeResponse {
            hosted: true,
            commit_index: if self.commit_stalls {
                0
            } else {
                log.len() as u64
            },
            durable_applied: 0,
            mismatch,
        })
    }
}

fn proposal() -> GroupProposal {
    GroupProposal {
        group: GROUP,
        entries: vec![
            (1, b"a".to_vec()),
            (1, b"b".to_vec()),
            (1, b"seal".to_vec()),
        ],
    }
}

fn soon() -> Instant {
    Instant::now() + Duration::from_millis(200)
}

#[tokio::test]
async fn every_entry_lands_in_order_and_the_seal_is_named() {
    let raft = FakeRaft::default();
    let seal = propose_group(&raft, proposal(), soon())
        .await
        .expect("committed");
    assert_eq!(
        seal,
        SealAt {
            group: GROUP,
            index: 3
        }
    );
    let log = raft.log.lock().expect("log");
    assert_eq!(log[0], b"a");
    assert_eq!(log[2], b"seal");
}

/// The new leader kept the later entries and lost an earlier one, so the
/// log order is no longer the source's.
#[tokio::test]
async fn an_entry_a_new_leader_replaced_ends_the_attempt() {
    let raft = FakeRaft {
        overwritten: HashMap::from([(1, b"no-op".to_vec())]),
        ..FakeRaft::default()
    };
    let error = propose_group(&raft, proposal(), soon())
        .await
        .expect_err("a mismatch");
    assert!(error.to_string().contains("index 1"), "{error}");
}

#[tokio::test]
async fn a_refused_propose_ends_the_attempt_with_the_rest_unproposed() {
    let raft = FakeRaft {
        refuse_at: Some(1),
        ..FakeRaft::default()
    };
    propose_group(&raft, proposal(), soon())
        .await
        .expect_err("refused");
    assert_eq!(raft.log.lock().expect("log").len(), 1);
}

#[tokio::test]
async fn a_commit_that_never_comes_ends_at_the_deadline() {
    let raft = FakeRaft {
        commit_stalls: true,
        ..FakeRaft::default()
    };
    let error = propose_group(&raft, proposal(), soon())
        .await
        .expect_err("a timeout");
    assert!(error.to_string().contains("did not commit"), "{error}");
}
