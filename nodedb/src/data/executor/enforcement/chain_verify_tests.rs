use super::*;

/// `(row id, contents)` in install order.
fn rows() -> Vec<(String, Vec<u8>)> {
    (1..=4)
        .map(|i| (format!("row-{i}"), format!("contents {i}").into_bytes()))
        .collect()
}

/// The links a chain over `rows` stores, and its head.
fn link(rows: &[(String, Vec<u8>)]) -> (Vec<ChainHead>, ChainHead) {
    let mut head = ChainHead::genesis();
    let mut links = Vec::new();
    for (_, contents) in rows {
        head = head.next(compute_chain_hash(&head.hash, head.seq + 1, contents));
        links.push(head.clone());
    }
    (links, head)
}

/// Walk `rows` in reverse key order, which differs from install order.
fn walk(head: ChainHead, rows: &[(String, Vec<u8>)], links: &[Option<ChainHead>]) -> ChainVerdict {
    let mut walk = ChainWalk::new(head);
    for ((id, _), link) in rows.iter().zip(links).rev() {
        walk.index(id, link.as_ref());
    }
    for ((id, contents), link) in rows.iter().zip(links).rev() {
        if let Some(link) = link {
            walk.check(id, link, contents);
        }
    }
    walk.finish()
}

#[test]
fn an_intact_chain_verifies_in_install_order() {
    let rows = rows();
    let (links, head) = link(&rows);
    let links: Vec<Option<ChainHead>> = links.into_iter().map(Some).collect();
    let verdict = walk(head.clone(), &rows, &links);
    assert_eq!(verdict.broken, None);
    assert_eq!(verdict.entries, 4);
    assert_eq!(verdict.last_hash, head.hash);
}

#[test]
fn a_tampered_body_breaks_at_its_row() {
    let mut rows = rows();
    let (links, head) = link(&rows);
    let links: Vec<Option<ChainHead>> = links.into_iter().map(Some).collect();
    rows[1].1 = b"tampered".to_vec();
    let verdict = walk(head, &rows, &links);
    let brk = verdict
        .broken
        .expect("a tampered body must break the chain");
    assert_eq!(brk.index, 1);
    assert_eq!(brk.document_id.as_deref(), Some("row-2"));
    assert_eq!(brk.found, links[1].as_ref().map(|l| l.hash.clone()));
    assert_ne!(brk.expected, brk.found);
    assert_eq!(verdict.entries, 1);
}

#[test]
fn a_tampered_link_breaks_at_its_row() {
    let rows = rows();
    let (links, head) = link(&rows);
    let mut links: Vec<Option<ChainHead>> = links.into_iter().map(Some).collect();
    if let Some(link) = links[2].as_mut() {
        link.hash = "f".repeat(64);
    }
    let verdict = walk(head, &rows, &links);
    let brk = verdict
        .broken
        .expect("a tampered link must break the chain");
    assert_eq!(brk.index, 2);
    assert_eq!(brk.document_id.as_deref(), Some("row-3"));
    assert_eq!(brk.found, Some("f".repeat(64)));
}

#[test]
fn a_missing_row_breaks_at_its_position() {
    let rows = rows();
    let (links, head) = link(&rows);
    let links: Vec<Option<ChainHead>> = links.into_iter().map(Some).collect();
    let kept: Vec<usize> = vec![0, 2, 3];
    let verdict = walk(
        head,
        &kept.iter().map(|&i| rows[i].clone()).collect::<Vec<_>>(),
        &kept.iter().map(|&i| links[i].clone()).collect::<Vec<_>>(),
    );
    let brk = verdict.broken.expect("a missing row must break the chain");
    assert_eq!(brk.index, 1);
    assert_eq!(brk.document_id, None);
    assert_eq!(verdict.entries, 1);
}

#[test]
fn a_missing_last_row_breaks_against_the_head() {
    let rows = rows();
    let (links, head) = link(&rows);
    let links: Vec<Option<ChainHead>> = links.into_iter().map(Some).collect();
    let verdict = walk(head, &rows[..3], &links[..3]);
    let brk = verdict
        .broken
        .expect("a truncated tail must break the chain");
    assert_eq!(brk.index, 3);
    assert_eq!(verdict.entries, 3);
}

#[test]
fn a_row_without_a_link_is_a_break() {
    let rows = rows();
    let (links, head) = link(&rows);
    let mut links: Vec<Option<ChainHead>> = links.into_iter().map(Some).collect();
    links.push(None);
    let mut with_extra = rows.clone();
    with_extra.push(("row-x".to_string(), b"unlinked".to_vec()));
    let verdict = walk(head, &with_extra, &links);
    let brk = verdict
        .broken
        .expect("an unlinked row must break the chain");
    assert_eq!(brk.document_id.as_deref(), Some("row-x"));
}

#[test]
fn an_empty_chain_is_valid() {
    let verdict = walk(ChainHead::genesis(), &[], &[]);
    assert_eq!(verdict.broken, None);
    assert_eq!(verdict.entries, 0);
    assert_eq!(verdict.last_hash, GENESIS_HASH);
}
