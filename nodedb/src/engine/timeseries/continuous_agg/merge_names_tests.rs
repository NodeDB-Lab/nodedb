use super::*;

fn names(list: &[&str]) -> Vec<String> {
    list.iter().map(|s| s.to_string()).collect()
}

#[test]
fn a_set_naming_every_source_takes_the_merged_name() {
    let mut set: HashSet<String> = names(&["a", "b", "c"]).into_iter().collect();
    assert!(rename_set(&mut set, &names(&["a", "b"]), "m").expect("uniform"));
    let mut held: Vec<&String> = set.iter().collect();
    held.sort();
    assert_eq!(held, vec!["c", "m"]);
}

#[test]
fn a_set_naming_no_source_is_unchanged() {
    let mut set: HashSet<String> = names(&["c"]).into_iter().collect();
    assert!(!rename_set(&mut set, &names(&["a", "b"]), "m").expect("uniform"));
    assert_eq!(set.len(), 1);
}

#[test]
fn a_set_naming_some_sources_is_refused() {
    let mut set: HashSet<String> = names(&["a"]).into_iter().collect();
    assert!(rename_set(&mut set, &names(&["a", "b"]), "m").is_err());
    let mut list = names(&["b"]);
    assert!(rename_vec(&mut list, &names(&["a", "b"]), "m").is_err());
}

/// Renaming twice is a no-op the second time: recovery may repeat it.
#[test]
fn renaming_is_idempotent() {
    let mut list = names(&["a", "b"]);
    assert!(rename_vec(&mut list, &names(&["a", "b"]), "m").expect("uniform"));
    assert!(!rename_vec(&mut list, &names(&["a", "b"]), "m").expect("uniform"));
    assert_eq!(list, names(&["m"]));
}
