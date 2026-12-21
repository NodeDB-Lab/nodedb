use nodedb_physical::physical_plan::ValidTimeBounds;
use nodedb_types::RowIdentity;

use super::*;

fn key() -> (DatabaseId, TenantId, String) {
    (DatabaseId::DEFAULT, TenantId::new(1), "docs".to_string())
}

fn sk(surrogate: u32) -> StorageKey {
    StorageKey::for_surrogate(Surrogate::new(surrogate))
}

fn view<'a>(
    overlay: &'a TxnOverlay,
    coll_key: &'a (DatabaseId, TenantId, String),
    valid_at_ms: Option<i64>,
) -> DocOverlayView<'a> {
    DocOverlayView {
        overlay,
        coll_key,
        base_visible: overlay.base_visible(coll_key),
        valid_at_ms,
        seen: HashSet::new(),
    }
}

fn additions(view: &DocOverlayView<'_>) -> Vec<(u32, Vec<u8>)> {
    let mut out = Vec::new();
    view.for_each_addition(|key, body| -> crate::Result<bool> {
        out.push((key.surrogate().as_u32(), body.to_vec()));
        Ok(true)
    })
    .expect("additions");
    out
}

/// A staged delete hides its base row, a staged put replaces it, an
/// untouched row stands, and only unvisited staged puts are additions.
#[test]
fn base_rows_resolve_against_the_staged_writes() {
    let coll = key();
    let mut overlay = TxnOverlay::new();
    overlay
        .insert_put(coll.clone(), 1, &RowIdentity::from_user_key("a"), vec![1])
        .expect("stage");
    overlay
        .insert_tombstone(coll.clone(), 2, &RowIdentity::from_user_key("b"))
        .expect("stage");
    overlay
        .insert_put(coll.clone(), 4, &RowIdentity::from_user_key("d"), vec![4])
        .expect("stage");
    let mut view = view(&overlay, &coll, None);
    assert!(matches!(
        view.resolve_base(&sk(1)).expect("resolve"),
        DocBaseRow::Staged(body) if body == vec![1]
    ));
    assert!(matches!(
        view.resolve_base(&sk(2)).expect("resolve"),
        DocBaseRow::Hidden
    ));
    assert!(matches!(
        view.resolve_base(&sk(3)).expect("resolve"),
        DocBaseRow::Base
    ));
    assert_eq!(additions(&view), vec![(4, vec![4])]);
}

/// A staged put whose interval excludes the read's instant hides its
/// base row and adds nothing.
#[test]
fn an_excluding_staged_put_hides_its_row() {
    let coll = key();
    let mut overlay = TxnOverlay::new();
    let early = ValidTimeBounds {
        from_ms: 0,
        until_ms: 10,
    };
    overlay
        .insert_put_valid(
            coll.clone(),
            1,
            &RowIdentity::from_user_key("a"),
            vec![1],
            early,
        )
        .expect("stage");
    overlay
        .insert_put_valid(
            coll.clone(),
            2,
            &RowIdentity::from_user_key("b"),
            vec![2],
            early,
        )
        .expect("stage");
    let mut late = view(&overlay, &coll, Some(20));
    assert!(matches!(
        late.resolve_base(&sk(1)).expect("resolve"),
        DocBaseRow::Hidden
    ));
    assert!(additions(&late).is_empty());
    let mut inside = view(&overlay, &coll, Some(5));
    assert!(matches!(
        inside.resolve_base(&sk(1)).expect("resolve"),
        DocBaseRow::Staged(_)
    ));
    assert_eq!(additions(&inside), vec![(2, vec![2])]);
}

/// A truncate hides every untouched base row.
#[test]
fn a_truncate_hides_untouched_base_rows() {
    let coll = key();
    let mut overlay = TxnOverlay::new();
    overlay.mark_truncated(coll.clone()).expect("truncate");
    let mut view = view(&overlay, &coll, None);
    assert!(matches!(
        view.resolve_base(&sk(9)).expect("resolve"),
        DocBaseRow::Hidden
    ));
}
