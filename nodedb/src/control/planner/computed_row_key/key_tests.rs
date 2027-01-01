use super::*;

#[test]
fn a_key_shows_its_alias() {
    let key = computed_row_key(2, "a");
    assert_ne!(key, "a");
    assert_eq!(computed_display_name(&key), "a");
    assert_eq!(computed_display_name(&format!("s.{key}")), "s.a");
    assert_eq!(computed_display_name("a"), "a");
    assert_eq!(computed_display_name("l.id"), "l.id");
}

#[test]
fn a_debug_rendering_shows_aliases() {
    let key = computed_row_key(0, "neg");
    let text = format!("{:?}", vec![key, "\0x".to_string()]);
    assert_eq!(decode_debug_text(&text), "[\"neg\", \"\\0x\"]");
}

#[test]
fn a_message_shows_aliases() {
    let key = computed_row_key(3, "u");
    assert_eq!(
        decode_text(&format!("column 's.{key}' is redacted")),
        "column 's.u' is redacted"
    );
}

#[test]
fn the_key_of_a_relation_column_shows_as_its_name() {
    let key = nodedb_query::expr::relation_row_key(3, "id");
    assert_eq!(computed_display_name(&key), "id");
    assert_eq!(computed_display_name(&format!("q.{key}")), "q.id");
    assert_eq!(decode_text(&format!("reads '{key}'")), "reads 'id'");
}
