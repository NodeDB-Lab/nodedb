use std::sync::{Arc, RwLock};

use nodedb_types::{CollectionKey, DatabaseId, Surrogate, TenantId};

use super::super::types::SurrogateAssigner;
use crate::control::security::credential::CredentialStore;
use crate::control::surrogate::registry::SurrogateRegistry;
use crate::control::surrogate::wal_appender::{NoopWalAppender, SurrogateWalAppender};

const T0: TenantId = TenantId::new(0);

fn open() -> (tempfile::TempDir, SurrogateAssigner) {
    let dir = tempfile::tempdir().expect("tempdir");
    let credentials =
        Arc::new(CredentialStore::open(&dir.path().join("system.redb")).expect("open"));
    let registry = Arc::new(RwLock::new(SurrogateRegistry::new()));
    let wal: Arc<dyn SurrogateWalAppender> = Arc::new(NoopWalAppender);
    (dir, SurrogateAssigner::new(registry, credentials, wal))
}

fn users() -> CollectionKey<'static> {
    CollectionKey::from_bare(DatabaseId::DEFAULT, "users")
}

#[tokio::test]
async fn a_batch_assigns_what_per_key_assignment_assigns() {
    let (_batch_dir, batch) = open();
    let (_single_dir, single) = open();
    let pks: Vec<Vec<u8>> = (0..300).map(|i| format!("k{i}").into_bytes()).collect();
    let refs: Vec<&[u8]> = pks.iter().map(Vec::as_slice).collect();

    let batched = batch
        .assign_bound_many(users(), T0, &refs)
        .await
        .expect("batch");
    let mut one_by_one = Vec::new();
    for pk in &refs {
        one_by_one.push(single.assign(users(), T0, pk).await.expect("single"));
    }
    assert_eq!(batched, one_by_one);
    let catalog = batch.credential_store.catalog();
    for (pk, surrogate) in refs.iter().zip(&batched) {
        assert_eq!(
            catalog
                .get_pk_for_surrogate(users(), T0, *surrogate)
                .expect("rev"),
            Some(pk.to_vec())
        );
    }
}

#[tokio::test]
async fn a_batch_gives_a_repeated_key_one_surrogate() {
    let (_dir, assigner) = open();
    let pks: [&[u8]; 3] = [b"a", b"b", b"a"];
    let out = assigner
        .assign_bound_many(users(), T0, &pks)
        .await
        .expect("assign");
    assert_eq!(out[0], out[2]);
    assert_ne!(out[0], out[1]);
    assert_eq!(assigner.current_hwm(), 2, "a repeated key draws nothing");
}

#[tokio::test]
async fn a_batch_keeps_existing_bindings() {
    let (_dir, assigner) = open();
    let first = assigner.assign(users(), T0, b"a").await.expect("assign");
    let pks: [&[u8]; 2] = [b"a", b"b"];
    let out = assigner
        .assign_bound_many(users(), T0, &pks)
        .await
        .expect("assign");
    assert_eq!(out[0], first);
    assert_ne!(out[1], first);
}

#[tokio::test]
async fn unbound_keys_draw_one_contiguous_range() {
    let (_dir, assigner) = open();
    let pks: Vec<Vec<u8>> = (0..64).map(|i| format!("k{i}").into_bytes()).collect();
    let refs: Vec<&[u8]> = pks.iter().map(Vec::as_slice).collect();
    let out = assigner
        .assign_bound_many(users(), T0, &refs)
        .await
        .expect("assign");
    let values: Vec<u32> = out.iter().map(|s| s.as_u32()).collect();
    let first = values[0];
    let expected: Vec<u32> = (first..first + 64).collect();
    assert_eq!(values, expected, "keys take the range in pks order");
    assert_eq!(assigner.current_hwm(), first + 63);
}

#[tokio::test]
async fn a_second_batch_of_the_same_keys_reuses_every_binding() {
    let (_dir, assigner) = open();
    let pks: [&[u8]; 3] = [b"a", b"b", b"c"];
    let first = assigner
        .assign_bound_many(users(), T0, &pks)
        .await
        .expect("assign");
    let hwm = assigner.current_hwm();
    let again = assigner
        .assign_bound_many(users(), T0, &pks)
        .await
        .expect("assign");
    assert_eq!(first, again);
    assert_eq!(assigner.current_hwm(), hwm, "bound keys draw nothing");
}

/// A load chunk that rewrites half of an earlier chunk's coordinates keeps
/// their surrogates, draws a range for the rest, and leaves every reverse
/// row pointing at its key.
#[tokio::test]
async fn a_later_overlapping_chunk_keeps_every_earlier_surrogate() {
    let (_dir, assigner) = open();
    let pks: Vec<Vec<u8>> = (0..450u32).map(|i| i.to_be_bytes().to_vec()).collect();
    let refs: Vec<&[u8]> = pks.iter().map(Vec::as_slice).collect();
    let first = assigner
        .assign_bound_many(users(), T0, &refs[..300])
        .await
        .expect("first chunk");
    let hwm = assigner.current_hwm();
    let second = assigner
        .assign_bound_many(users(), T0, &refs[150..])
        .await
        .expect("second chunk");
    assert_eq!(
        &second[..150],
        &first[150..],
        "overwritten cells keep identity"
    );
    let drawn: Vec<u32> = second[150..].iter().map(|s| s.as_u32()).collect();
    assert_eq!(drawn, (hwm + 1..=hwm + 150).collect::<Vec<_>>());
    let catalog = assigner.credential_store.catalog();
    for (pk, surrogate) in refs[150..].iter().zip(&second) {
        assert_eq!(
            catalog
                .get_pk_for_surrogate(users(), T0, *surrogate)
                .expect("rev"),
            Some(pk.to_vec())
        );
    }
}

#[tokio::test]
async fn a_mixed_batch_reuses_bound_keys_and_draws_a_range_for_the_rest() {
    let (_dir, assigner) = open();
    let a = assigner.assign(users(), T0, b"a").await.expect("assign");
    let c = assigner.assign(users(), T0, b"c").await.expect("assign");
    let hwm = assigner.current_hwm();
    let pks: [&[u8]; 6] = [b"a", b"x", b"c", b"y", b"x", b"z"];
    let out = assigner
        .assign_bound_many(users(), T0, &pks)
        .await
        .expect("assign");
    assert_eq!(out[0], a);
    assert_eq!(out[2], c);
    assert_eq!(out[1], out[4], "a repeated key gets one surrogate");
    let drawn = [out[1].as_u32(), out[3].as_u32(), out[5].as_u32()];
    assert_eq!(drawn, [hwm + 1, hwm + 2, hwm + 3]);
    assert_eq!(assigner.current_hwm(), hwm + 3);
}

#[tokio::test]
async fn a_batch_past_the_flush_threshold_persists_the_watermark() {
    let (_dir, assigner) = open();
    let n = crate::control::surrogate::registry::FLUSH_OPS_THRESHOLD as usize;
    let pks: Vec<Vec<u8>> = (0..n).map(|i| format!("k{i}").into_bytes()).collect();
    let refs: Vec<&[u8]> = pks.iter().map(Vec::as_slice).collect();
    assigner
        .assign_bound_many(users(), T0, &refs)
        .await
        .expect("assign");
    let persisted = assigner
        .credential_store
        .catalog()
        .get_surrogate_hwm()
        .expect("hwm");
    assert_eq!(persisted, n as u32);
}

#[test]
fn bind_many_is_first_wins() {
    let (_dir, assigner) = open();
    assigner
        .bind(users(), T0, b"a", Surrogate::new(10))
        .expect("bind");
    let rows: [(&[u8], Surrogate); 3] = [
        (b"a", Surrogate::new(20)),
        (b"b", Surrogate::new(30)),
        (b"b", Surrogate::new(40)),
    ];
    let out = assigner.bind_many(users(), T0, &rows).expect("bind");
    assert_eq!(
        out,
        vec![Surrogate::new(10), Surrogate::new(30), Surrogate::new(30)]
    );
    let catalog = assigner.credential_store.catalog();
    assert_eq!(
        catalog
            .get_pk_for_surrogate(users(), T0, Surrogate::new(30))
            .expect("rev"),
        Some(b"b".to_vec())
    );
    for lost in [20, 40] {
        assert_eq!(
            catalog
                .get_pk_for_surrogate(users(), T0, Surrogate::new(lost))
                .expect("rev"),
            None
        );
    }
    assert!(
        assigner.current_hwm() >= 30,
        "the watermark rises past a bind"
    );
}

#[test]
fn bind_many_restores_hwm_even_if_wal_append_fails() {
    struct FailingWalAppender;
    impl SurrogateWalAppender for FailingWalAppender {
        fn record_alloc_to_wal(&self, _hi: u32) -> crate::Result<()> {
            Ok(())
        }
        fn record_binds_to_wal(
            &self,
            _key: CollectionKey<'_>,
            _tenant_id: TenantId,
            _binds: &[(u32, &[u8])],
        ) -> crate::Result<()> {
            Err(crate::Error::Internal {
                detail: "injected WAL failure".into(),
            })
        }
    }

    let dir = tempfile::tempdir().expect("tempdir");
    let credentials =
        Arc::new(CredentialStore::open(&dir.path().join("system.redb")).expect("open"));
    let registry = Arc::new(RwLock::new(SurrogateRegistry::new()));
    let assigner = SurrogateAssigner::new(registry, credentials, Arc::new(FailingWalAppender));

    let rows: [(&[u8], Surrogate); 1] = [(b"k", Surrogate::new(50))];
    let err = assigner
        .bind_many(users(), T0, &rows)
        .expect_err("WAL failure propagates");
    assert!(err.to_string().contains("injected WAL failure"), "{err}");
    assert!(
        assigner.current_hwm() >= 50,
        "watermark must advance past committed catalog binding"
    );
}
