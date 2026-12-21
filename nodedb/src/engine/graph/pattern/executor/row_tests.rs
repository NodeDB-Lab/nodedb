use super::*;

#[test]
fn a_row_tells_unbound_null_and_text_apart() {
    let mut row = BindingRow::new();
    row.insert("n".into(), Value::Null);
    bind_text(&mut row, "a", "alice");
    bind_text(&mut row, "a", "bob");
    assert_eq!(lookup(&row, "a"), Bound::Text("alice"), "a binding is kept");
    assert_eq!(lookup(&row, "n"), Bound::Null);
    assert_eq!(lookup(&row, "x"), Bound::Unbound);
}

#[test]
fn equal_rows_share_a_fingerprint_in_any_order() {
    let mut a = BindingRow::new();
    let mut b = BindingRow::new();
    for (k, v) in [("x", 1), ("y", 2), ("z", 3)] {
        a.insert(k.into(), Value::Integer(v));
    }
    for (k, v) in [("z", 3), ("y", 2), ("x", 1)] {
        b.insert(k.into(), Value::Integer(v));
    }
    assert_eq!(row_fingerprint(&a).unwrap(), row_fingerprint(&b).unwrap());
    b.insert("x".into(), Value::Integer(9));
    assert_ne!(row_fingerprint(&a).unwrap(), row_fingerprint(&b).unwrap());
}

#[test]
fn hidden_edge_properties_are_stripped() {
    let mut row = BindingRow::new();
    bind_text(&mut row, "r", "a|L|b");
    row.insert(edge_properties_key("r"), Value::Object(Default::default()));
    assert!(edge_properties(&row, "r").is_some());
    row.insert(order_key(0), Value::Integer(1));
    assert_ne!(
        visible_fingerprint(&row).unwrap(),
        row_fingerprint(&row).unwrap()
    );
    strip_hidden(&mut row);
    assert_eq!(row.len(), 1);
    assert!(edge_properties(&row, "r").is_none());
}

#[test]
fn hidden_match_keys_preserve_fingerprint_and_strip() {
    let mut source = BindingRow::new();
    bind_text(&mut source, "a", "alice");
    bind_text(&mut source, "b", "bob");
    source.insert(edge_properties_key("r"), Value::Object(Default::default()));

    let mut projected = BindingRow::from([("a.id".to_string(), Value::Null)]);
    attach_match_identity(&mut projected, match_bindings(&source));
    assert!(projected.contains_key(MATCH_IDENTITY_KEY));
    if let Some(Value::Object(identity)) = projected.get(MATCH_IDENTITY_KEY) {
        assert!(identity.contains_key("a"));
        assert!(identity.contains_key("b"));
        assert!(!identity.contains_key(&edge_properties_key("r")));
    } else {
        panic!("expected match identity object");
    }

    let mut other_source = BindingRow::new();
    bind_text(&mut other_source, "a", "carol");
    bind_text(&mut other_source, "b", "dave");
    let mut other_projected = BindingRow::from([("a.id".to_string(), Value::Null)]);
    attach_match_identity(&mut other_projected, match_bindings(&other_source));

    assert_ne!(
        row_fingerprint(&projected).unwrap(),
        row_fingerprint(&other_projected).unwrap(),
        "distinct matches must keep distinct fingerprints across projection"
    );
    assert_eq!(
        visible_fingerprint(&projected).unwrap(),
        visible_fingerprint(&other_projected).unwrap(),
        "DISTINCT must ignore hidden match keys"
    );

    strip_hidden(&mut projected);
    assert_eq!(projected.len(), 1);
    assert_eq!(projected["a.id"], Value::Null);
}

/// The bindings of one match before projection.
fn bindings(entries: &[(&str, &str)]) -> BindingRow {
    entries
        .iter()
        .map(|(k, v)| ((*k).to_string(), Value::String((*v).to_string())))
        .collect()
}

#[test]
fn two_matches_that_project_alike_keep_distinct_fingerprints() {
    let first = bindings(&[("a", "x"), ("b", "d")]);
    let second = bindings(&[("a", "y"), ("b", "d")]);
    let mut row_one = bindings(&[("b", "d")]);
    let mut row_two = bindings(&[("b", "d")]);
    attach_match_identity(&mut row_one, match_bindings(&first));
    attach_match_identity(&mut row_two, match_bindings(&second));
    assert_ne!(
        row_fingerprint(&row_one).unwrap(),
        row_fingerprint(&row_two).unwrap()
    );
    assert_eq!(
        visible_fingerprint(&row_one).unwrap(),
        visible_fingerprint(&row_two).unwrap(),
        "DISTINCT still sees one row"
    );
    strip_hidden(&mut row_one);
    assert_eq!(row_one, bindings(&[("b", "d")]));
}

#[test]
fn a_row_that_shows_every_binding_carries_no_identity() {
    let mut row = bindings(&[("a", "x"), ("b", "d")]);
    let before = row.clone();
    attach_match_identity(&mut row, match_bindings(&before));
    assert_eq!(row, before);
}

#[test]
fn an_unnamed_part_of_the_pattern_leaves_a_hidden_slot() {
    let mut row = bindings(&[("b", "d")]);
    bind_unnamed(&mut row, 0, Unnamed::Source, "c");
    let mut shown = bindings(&[("b", "d")]);
    attach_match_identity(&mut shown, match_bindings(&row));
    assert!(
        shown.contains_key(MATCH_IDENTITY_KEY),
        "the unnamed source is not in the visible row"
    );
    let mut other = bindings(&[("b", "d")]);
    bind_unnamed(&mut other, 0, Unnamed::Source, "b");
    let mut other_shown = bindings(&[("b", "d")]);
    attach_match_identity(&mut other_shown, match_bindings(&other));
    assert_ne!(
        row_fingerprint(&shown).unwrap(),
        row_fingerprint(&other_shown).unwrap()
    );
}

#[test]
fn property_and_order_keys_are_not_part_of_the_identity() {
    let mut row = bindings(&[("a", "x")]);
    row.insert(edge_properties_key("r"), Value::Object(Default::default()));
    row.insert(order_key(0), Value::Integer(1));
    record_trail_edge(&mut row, "col", "a", "L", "b", "p1");
    assert_eq!(match_bindings(&row), bindings(&[("a", "x")]));
}

#[test]
fn parallel_edge_ids_stay_distinct_in_match_identity_and_trail() {
    let mut r1 = bindings(&[("a", "x"), ("r", "x|L|y"), ("b", "y")]);
    bind_edge_id(&mut r1, "r", "p1");
    let mut r2 = bindings(&[("a", "x"), ("r", "x|L|y"), ("b", "y")]);
    bind_edge_id(&mut r2, "r", "p2");
    assert_ne!(match_bindings(&r1), match_bindings(&r2));
    record_trail_edge(&mut r1, "col", "x", "L", "y", "p1");
    assert!(trail_contains_edge(&r1, "col", "x", "L", "y", "p1"));
    assert!(!trail_contains_edge(&r1, "col", "x", "L", "y", "p2"));
    clear_trail(&mut r1);
    assert!(!trail_contains_edge(&r1, "col", "x", "L", "y", "p1"));
    strip_hidden(&mut r1);
    assert!(edge_id(&r1, "r").is_none());
}

#[test]
fn a_later_unnamed_binding_does_not_overwrite_an_earlier_one() {
    let mut input = BindingRow::new();
    bind_unnamed(&mut input, 0, Unnamed::Source, "a");
    let mut row = input.clone();
    bind_unnamed(&mut row, 0, Unnamed::Source, "b");
    keep_earlier_unnamed(&input, &mut row);
    assert!(input.iter().all(|(key, value)| row.get(key) == Some(value)));
    assert_eq!(row.len(), 2);
}
