use std::sync::{Arc, RwLock};

use nodedb_types::CollectionKey;

use super::*;
use crate::control::security::credential::CredentialStore;
use crate::control::surrogate::registry::SurrogateRegistry;
use crate::control::surrogate::{NoopWalAppender, SurrogateAssigner, SurrogateWalAppender};
use crate::types::{DatabaseId, TenantId, VShardId};
use crate::wal::manager::{RedoChunkPlacement, WalManager};
use crate::wal::redo::frame::push_frame;
use crate::wal::redo::read_stream_page;
use crate::wal::{RedoChunkHeader, RedoChunkRef, RedoSubRecord, chunk_crc};

const IDENTITIES: u32 = 60;

fn assigner(dir: &std::path::Path) -> SurrogateAssigner {
    let credentials =
        Arc::new(CredentialStore::open(&dir.join("system.redb")).expect("credentials"));
    let registry = Arc::new(RwLock::new(SurrogateRegistry::new()));
    let wal: Arc<dyn SurrogateWalAppender> = Arc::new(NoopWalAppender);
    SurrogateAssigner::new(registry, credentials, wal)
}

fn identity(index: u32) -> ReplicatedIdentity {
    ReplicatedIdentity {
        collection: "orders".into(),
        pk_bytes: format!("order-{index}").into_bytes(),
        surrogate: 1_000 + index,
    }
}

/// Content with a header, every identity, and a few sub-records.
fn content() -> Vec<u8> {
    let header = RedoContentHeader {
        version: 1,
        calvin_stamp: None,
        cross_shard_applied: None,
        user_roles: Vec::new(),
        sum_targets: Vec::new(),
        pins: Default::default(),
    };
    let mut out = Vec::new();
    push_frame(&mut out, RedoFrameTag::Header, &header).expect("header");
    for index in 0..IDENTITIES {
        push_frame(&mut out, RedoFrameTag::Identity, &identity(index)).expect("identity");
    }
    for byte in 0..4u8 {
        let op = RedoSubRecord {
            record_type: 7,
            payload: vec![byte; 40],
        };
        push_frame(&mut out, RedoFrameTag::Op, &op).expect("op");
    }
    out
}

fn append(wal: &WalManager, content: &[u8]) -> RedoStreamRef {
    let stream = RedoStreamId::Session {
        vshard: 0,
        idempotency_key: 12,
    };
    let placement = RedoChunkPlacement {
        tenant_id: TenantId::new(1),
        vshard_id: VShardId::new(0),
        database_id: DatabaseId::DEFAULT,
    };
    let mut chunks = Vec::new();
    for (index, bytes) in (0u32..).zip(content.chunks(150)) {
        let header = RedoChunkHeader {
            stream,
            group_id: 1,
            term: 1,
            len: content.len() as u64,
            index,
        };
        let lsns = wal
            .append_redo_chunk(1 + u64::from(index), placement, header, bytes)
            .expect("chunk");
        chunks.push(RedoChunkRef {
            index,
            first_lsn: lsns.first.as_u64(),
            last_lsn: lsns.last.as_u64(),
            len: bytes.len() as u64,
            crc: chunk_crc(bytes),
        });
    }
    wal.sync().expect("sync");
    RedoStreamRef {
        stream,
        len: content.len() as u64,
        chunks,
        publish_position: None,
        entry: None,
        stamp_floor: None,
        keys: Default::default(),
    }
}

/// Binding the identities one page at a time leaves the catalog as one
/// bind of every identity leaves it.
#[test]
fn a_paged_bind_matches_a_whole_bind() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = WalManager::open_for_testing(&dir.path().join("wal")).expect("wal");
    let reference = append(&wal, &content());
    let tenant = TenantId::new(1);
    let database = DatabaseId::DEFAULT;

    let paged_dir = tempfile::tempdir().expect("tempdir");
    let paged = assigner(paged_dir.path());
    let mut header = None;
    let mut from = 0;
    let mut pages = 0;
    loop {
        let page = read_stream_page::<nodedb_wal::LazyWalReader>(
            &wal.read_source(),
            reference.clone(),
            RedoStreamSection::Identities,
            from,
            256,
        )
        .expect("page");
        let identities =
            page_identities(reference.stream, &page.frames, &mut header).expect("identities");
        if !identities.is_empty() {
            bind_carried_identities(&paged, database, tenant, &identities).expect("bind");
        }
        pages += 1;
        from = page.next;
        if page.done {
            break;
        }
    }
    assert!(pages > 3, "{pages} pages");
    assert!(header.is_some(), "the first page carries the header");

    let whole_dir = tempfile::tempdir().expect("tempdir");
    let whole = assigner(whole_dir.path());
    let every: Vec<CarriedIdentity> = (0..IDENTITIES)
        .map(|index| {
            let identity = identity(index);
            CarriedIdentity {
                collection: identity.collection,
                pk_bytes: identity.pk_bytes,
                surrogate: Surrogate::new(identity.surrogate),
            }
        })
        .collect();
    bind_carried_identities(&whole, database, tenant, &every).expect("bind");

    let key = CollectionKey::from_bare(database, "orders");
    for index in 0..IDENTITIES {
        let pk = identity(index).pk_bytes;
        let from_pages = paged.lookup_bound(key, tenant, &pk).expect("lookup");
        let from_whole = whole.lookup_bound(key, tenant, &pk).expect("lookup");
        assert_eq!(from_pages, from_whole);
        assert_eq!(from_pages, Some(Surrogate::new(1_000 + index)));
    }
}

/// A page whose first record is not the header is refused.
#[test]
fn an_identity_page_without_the_header_first_is_refused() {
    let mut frames = Vec::new();
    push_frame(&mut frames, RedoFrameTag::Identity, &identity(0)).expect("identity");
    let stream = RedoStreamId::Session {
        vshard: 0,
        idempotency_key: 1,
    };
    assert!(page_identities(stream, &frames, &mut None).is_err());
}
