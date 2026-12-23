use super::*;

const CODE: u32 = 910_042;

#[track_caller]
fn assert_named(text: &str) {
    assert_eq!(text_srid_use(text, CODE), SridUse::Named, "{text}");
}

#[track_caller]
fn assert_absent(text: &str) {
    assert_eq!(text_srid_use(text, CODE), SridUse::Absent, "{text}");
}

#[track_caller]
fn assert_unreadable(text: &str) {
    assert_eq!(text_srid_use(text, CODE), SridUse::Unreadable, "{text}");
}

#[test]
fn expression_text_names_only_srid_roles() {
    assert_named("ST_Transform(geom, 910042)");
    assert_absent("amount < 910042");
    assert_absent("");
}

#[test]
fn check_text_with_new_and_subqueries_parses_as_sql() {
    assert_named("ST_SRID(ST_Transform(NEW.loc, 910042)) = 910042");
    assert_absent("NEW.amount < 910042");
    assert_named(
        "EXISTS (SELECT 1 FROM zones z WHERE ST_Intersects(z.g, \
         ST_SetSRID(NEW.loc, 910042)))",
    );
    assert_absent("EXISTS (SELECT 1 FROM zones z WHERE z.code = 910042)");
}

#[test]
fn statement_text_names_geometry_literals() {
    assert_named("INSERT INTO log (g) VALUES ('SRID=910042;POINT(1 2)')");
    assert_absent("INSERT INTO log (n) VALUES (910042)");
}

#[test]
fn a_cast_to_a_geometry_type_names_its_code() {
    assert_named("SELECT CAST(g AS GEOMETRY(Point, 910042)) FROM parcels");
    assert_absent("SELECT CAST(g AS GEOMETRY(Point, 4326)) FROM parcels");
}

/// Text no parser takes counts when it holds the code as a whole number or
/// as the SRID bytes of a hex EWKB literal.
#[test]
fn unparsed_text_counts_when_it_holds_the_code() {
    assert_unreadable("INSERT INTO logs { g: ST_SetSRID(NEW.g, 910042) }");
    assert_unreadable("INSERT INTO logs { g: ST_SetSRID(NEW.g, '0910042') }");
    for srid in [CODE.swap_bytes(), CODE] {
        assert_unreadable(&format!("INSERT INTO logs {{ g: '0101000020{srid:08X}' }}"));
    }
    assert_absent("INSERT INTO logs { g: ST_SetSRID(NEW.g, 4326) }");
    assert_absent("INSERT INTO logs { n: 19100427, m: 1910042 }");
}

/// A DDL statement parses, but its column types are no expressions.
#[test]
fn a_ddl_statement_counts_when_it_holds_the_code() {
    assert_unreadable("CREATE TABLE sites (g GEOMETRY(Point, 910042))");
    assert_absent("CREATE TABLE sites (g GEOMETRY(Point, 4326))");
}

#[test]
fn a_computed_srid_argument_counts_when_the_text_holds_the_code() {
    assert_unreadable("ST_SetSRID(g, CASE WHEN n > 0 THEN 910042 ELSE 4326 END)");
    assert_absent("ST_SetSRID(g, CASE WHEN n > 0 THEN 3857 ELSE 4326 END)");
    assert_absent("ST_X(ST_SetSRID(g, 4326)) > 910042");
}
