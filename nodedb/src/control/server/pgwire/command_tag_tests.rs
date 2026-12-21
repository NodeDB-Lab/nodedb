use super::*;

#[test]
fn insert_gets_oid_then_rows() {
    let tag: pgwire::messages::response::CommandComplete = dml_tag("INSERT", 3).into();
    assert_eq!(tag.tag, "INSERT 0 3");
}

#[test]
fn update_gets_rows_only() {
    let tag: pgwire::messages::response::CommandComplete = dml_tag("UPDATE", 2).into();
    assert_eq!(tag.tag, "UPDATE 2");
}

#[test]
fn truncate_drops_the_count() {
    let tag: pgwire::messages::response::CommandComplete = dml_tag("TRUNCATE", 9).into();
    assert_eq!(tag.tag, "TRUNCATE");
}

#[test]
fn render_follows_the_outcome_verb() {
    let tag: pgwire::messages::response::CommandComplete = render(DmlOutcome {
        verb: "INSERT",
        affected: 3,
    })
    .into();
    assert_eq!(tag.tag, "INSERT 0 3");
}

#[test]
fn nodedb_specific_command_keeps_its_count() {
    let tag: pgwire::messages::response::CommandComplete = dml_tag("UPSERT", 1).into();
    assert_eq!(tag.tag, "UPSERT 1");
}

#[test]
fn returning_query_tag_formats_dml_complete_tags() {
    assert_eq!(returning_query_tag("INSERT"), "INSERT 0");
    assert_eq!(returning_query_tag("UPDATE"), "UPDATE");
    assert_eq!(returning_query_tag("DELETE"), "DELETE");
    assert_eq!(returning_query_tag("MERGE"), "MERGE");
    assert_eq!(returning_query_tag("UPSERT"), "UPSERT");
    let insert_tag: pgwire::messages::response::CommandComplete =
        Tag::new(returning_query_tag("INSERT")).with_rows(2).into();
    assert_eq!(insert_tag.tag, "INSERT 0 2");
    let update_tag: pgwire::messages::response::CommandComplete =
        Tag::new(returning_query_tag("UPDATE")).with_rows(1).into();
    assert_eq!(update_tag.tag, "UPDATE 1");
}
