use super::*;

/// A forward with no answer can have appended the entry. It is an
/// unknown outcome, never a config error and never retried.
#[test]
fn a_lost_metadata_answer_is_an_unknown_outcome() {
    let unanswered = metadata_propose_error(ClusterError::Unanswered {
        node_id: 2,
        detail: "connection lost".into(),
    });
    assert!(matches!(unanswered, Error::DeadlineExceeded { .. }));

    let timed_out = metadata_propose_error(ClusterError::ShardTimeout {
        vshard_id: 0,
        elapsed_ms: 50,
    });
    assert!(matches!(timed_out, Error::DeadlineExceeded { .. }));
}

/// A forward that never went out proposed nothing. The caller waits for
/// a leader and re-proposes.
#[test]
fn an_unsent_metadata_forward_waits_for_a_leader() {
    let unsent = metadata_propose_error(ClusterError::Transport {
        detail: "connect to node 2 refused".into(),
    });
    assert!(matches!(unsent, Error::MetadataLeaderUnavailable));

    let stale = metadata_propose_error(ClusterError::Raft(RaftError::NotLeader {
        leader_hint: Some(2),
        term: 3,
    }));
    assert!(matches!(stale, Error::MetadataLeaderUnavailable));

    let moving =
        metadata_propose_error(ClusterError::Raft(RaftError::LeadershipTransferInProgress));
    assert!(matches!(moving, Error::MetadataLeaderUnavailable));
}

#[test]
fn an_entry_no_peer_can_receive_is_refused() {
    check_entry_size(MAX_METADATA_ENTRY_BYTES).expect("fits");
    assert!(matches!(
        check_entry_size(MAX_METADATA_ENTRY_BYTES + 1),
        Err(Error::ExecutionLimitExceeded { .. })
    ));
}

/// A replaced module of the largest size travels twice: the new one, and the
/// old one in the image that restores it. Both fit one entry.
#[test]
fn a_replaced_module_of_the_largest_size_fits_one_entry() {
    use crate::control::catalog_entry::{self, CatalogEntry};
    use crate::control::planner::wasm::WasmConfig;
    use crate::control::security::catalog::StoredFunction;
    use nodedb_cluster::{MetadataEntry, encode_entry};

    // Every byte is 0x80 or above, the widest form in an integer array.
    let module = vec![0xff; WasmConfig::default().max_binary_size];
    let function = StoredFunction::wasm_for_test("f", Some("hash".into()), Some(module));
    let payload = catalog_entry::encode(&CatalogEntry::PutFunction(Box::new(function)))
        .expect("encode the function");
    let one = MetadataEntry::CatalogDdl { payload };
    let entries = vec![one.clone(), one];
    let encoded = encode_entry(&MetadataEntry::Batch { entries }).expect("encode the batch");
    check_entry_size(encoded.len()).expect("fits");
}
