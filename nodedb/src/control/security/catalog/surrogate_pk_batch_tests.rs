use nodedb_types::{CollectionKey, DatabaseId, Surrogate, TenantId};

use super::BatchBinding;
use crate::control::security::catalog::SystemCatalog;

const T0: TenantId = TenantId::new(0);

fn open() -> (tempfile::TempDir, SystemCatalog) {
    let dir = tempfile::tempdir().expect("tempdir");
    let cat = SystemCatalog::open(&dir.path().join("system.redb")).expect("open catalog");
    (dir, cat)
}

fn users() -> CollectionKey<'static> {
    CollectionKey::from_bare(DatabaseId::DEFAULT, "users")
}

#[test]
fn a_batch_writes_forward_and_reverse_rows() {
    let (_dir, cat) = open();
    let rows: [(&[u8], Surrogate); 2] =
        [(b"alice", Surrogate::new(3)), (b"bob", Surrogate::new(4))];
    let out = cat.put_surrogates(users(), T0, &rows).expect("put");
    assert!(out.iter().all(|b| b.inserted));
    for (pk, surrogate) in rows {
        assert_eq!(
            cat.get_surrogate_for_pk(users(), T0, pk).expect("get"),
            Some(surrogate)
        );
        assert_eq!(
            cat.get_pk_for_surrogate(users(), T0, surrogate)
                .expect("get rev"),
            Some(pk.to_vec())
        );
    }
}

#[test]
fn an_existing_binding_wins_over_the_batch() {
    let (_dir, cat) = open();
    cat.put_surrogate(users(), T0, b"alice", Surrogate::new(9))
        .expect("put");
    let rows: [(&[u8], Surrogate); 1] = [(b"alice", Surrogate::new(5))];
    let out = cat.put_surrogates(users(), T0, &rows).expect("put");
    assert_eq!(
        out,
        vec![BatchBinding {
            surrogate: Surrogate::new(9),
            inserted: false
        }]
    );
    assert_eq!(
        cat.get_pk_for_surrogate(users(), T0, Surrogate::new(5))
            .expect("get rev"),
        None,
        "a losing surrogate writes no reverse row"
    );
}

#[test]
fn a_key_repeated_in_one_batch_binds_its_first_surrogate() {
    let (_dir, cat) = open();
    let rows: [(&[u8], Surrogate); 2] =
        [(b"alice", Surrogate::new(1)), (b"alice", Surrogate::new(2))];
    let out = cat.put_surrogates(users(), T0, &rows).expect("put");
    assert_eq!(out[0].surrogate, Surrogate::new(1));
    assert!(out[0].inserted);
    assert_eq!(out[1].surrogate, Surrogate::new(1));
    assert!(!out[1].inserted);
    assert_eq!(
        cat.get_pk_for_surrogate(users(), T0, Surrogate::new(2))
            .expect("get rev"),
        None
    );
}

#[test]
fn the_watermark_commits_with_the_batch() {
    let (_dir, cat) = open();
    let rows: [(&[u8], Surrogate); 1] = [(b"alice", Surrogate::new(7))];
    cat.put_surrogates_with_hwm(users(), T0, &rows, Some(7))
        .expect("put");
    assert_eq!(cat.get_surrogate_hwm().expect("hwm"), 7);
}

/// A later batch that rewrites half the keys of an earlier one keeps
/// every earlier binding, binds the new keys, and leaves the reverse
/// table the exact inverse of the forward table.
#[test]
fn a_later_overlapping_batch_keeps_bindings_and_the_reverse_map_inverse() {
    let (_dir, cat) = open();
    let pks: Vec<Vec<u8>> = (0..400u32).map(|i| i.to_be_bytes().to_vec()).collect();
    let first: Vec<(&[u8], Surrogate)> = pks[..300]
        .iter()
        .enumerate()
        .rev()
        .map(|(i, pk)| (pk.as_slice(), Surrogate::new(1 + i as u32)))
        .collect();
    cat.put_surrogates(users(), T0, &first)
        .expect("first batch");
    let second: Vec<(&[u8], Surrogate)> = pks[150..]
        .iter()
        .enumerate()
        .map(|(i, pk)| (pk.as_slice(), Surrogate::new(10_000 + i as u32)))
        .collect();
    let out = cat
        .put_surrogates(users(), T0, &second)
        .expect("second batch");
    for (i, binding) in out.iter().enumerate() {
        let index = 150 + i;
        if index < 300 {
            assert_eq!(binding.surrogate, Surrogate::new(1 + index as u32));
            assert!(!binding.inserted);
        } else {
            assert_eq!(binding.surrogate, Surrogate::new(10_000 + i as u32));
            assert!(binding.inserted);
        }
    }
    let scanned = cat
        .scan_surrogates_for_collection(users(), T0)
        .expect("scan");
    assert_eq!(scanned.len(), 400);
    for (pk, surrogate) in &scanned {
        assert_eq!(
            cat.get_pk_for_surrogate(users(), T0, *surrogate)
                .expect("rev"),
            Some(pk.clone())
        );
    }
    for losing in 10_000..10_150u32 {
        assert_eq!(
            cat.get_pk_for_surrogate(users(), T0, Surrogate::new(losing))
                .expect("rev"),
            None,
            "a losing carried surrogate writes no reverse row"
        );
    }
    let refs: Vec<&[u8]> = pks.iter().map(Vec::as_slice).collect();
    let read = cat
        .get_surrogates_for_pks(users(), T0, &refs)
        .expect("read");
    for (pk, hit) in refs.iter().zip(&read) {
        assert_eq!(
            *hit,
            cat.get_surrogate_for_pk(users(), T0, pk).expect("get")
        );
    }
}

#[test]
fn a_batch_read_answers_in_key_order() {
    let (_dir, cat) = open();
    cat.put_surrogate(users(), T0, b"bob", Surrogate::new(2))
        .expect("put");
    let pks: [&[u8]; 2] = [b"alice", b"bob"];
    assert_eq!(
        cat.get_surrogates_for_pks(users(), T0, &pks).expect("get"),
        vec![None, Some(Surrogate::new(2))]
    );
}
