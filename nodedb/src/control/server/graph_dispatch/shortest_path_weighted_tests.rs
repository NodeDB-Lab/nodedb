use super::*;

#[test]
fn arena_reconstruct_walks_parent_chain() {
    let arena = vec![
        ArenaNode {
            name: "a".to_string(),
            parent: None,
        },
        ArenaNode {
            name: "b".to_string(),
            parent: Some(0),
        },
        ArenaNode {
            name: "c".to_string(),
            parent: Some(1),
        },
    ];
    assert_eq!(reconstruct_arena(&arena, 2), vec!["a", "b", "c"]);
}
