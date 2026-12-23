// SPDX-License-Identifier: BUSL-1.1

//! Unit tests for `DROP TOPIC [IF EXISTS] <name>` parsing.

use super::strip_if_exists;

#[test]
fn strip_if_exists_parses_drop_topic_forms() {
    let (if_exists, rem) = strip_if_exists(&["DROP", "TOPIC", "IF", "EXISTS", "events"], 2);
    assert!(if_exists);
    assert_eq!(rem, vec!["DROP", "TOPIC", "events"]);

    let (if_exists, rem) = strip_if_exists(&["DROP", "TOPIC", "if", "exists", "events"], 2);
    assert!(if_exists);
    assert_eq!(rem, vec!["DROP", "TOPIC", "events"]);

    let (if_exists, rem) = strip_if_exists(&["DROP", "TOPIC", "IF", "EXISTS"], 2);
    assert!(if_exists);
    assert_eq!(rem.len(), 2);

    let (if_exists, rem) = strip_if_exists(&["DROP", "TOPIC", "IF"], 2);
    assert!(!if_exists);
    assert_eq!(rem, vec!["DROP", "TOPIC", "IF"]);

    let (if_exists, rem) = strip_if_exists(&["DROP", "TOPIC", "events"], 2);
    assert!(!if_exists);
    assert_eq!(rem, vec!["DROP", "TOPIC", "events"]);
}
