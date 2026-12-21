use super::*;

const CODE: u32 = 910_042;

#[test]
fn expression_text_names_only_srid_roles() {
    assert!(text_names_srid("ST_Transform(geom, 910042)", CODE));
    assert!(!text_names_srid("amount < 910042", CODE));
    assert!(!text_names_srid("", CODE));
}

#[test]
fn check_text_with_new_and_subqueries_parses_as_sql() {
    assert!(text_names_srid(
        "ST_SRID(ST_Transform(NEW.loc, 910042)) = 910042",
        CODE
    ));
    assert!(!text_names_srid("NEW.amount < 910042", CODE));
    assert!(text_names_srid(
        "EXISTS (SELECT 1 FROM zones z WHERE ST_Intersects(z.g, \
         ST_SetSRID(NEW.loc, 910042)))",
        CODE
    ));
    assert!(!text_names_srid(
        "EXISTS (SELECT 1 FROM zones z WHERE z.code = 910042)",
        CODE
    ));
}

#[test]
fn statement_text_names_geometry_literals() {
    assert!(text_names_srid(
        "INSERT INTO log (g) VALUES ('SRID=910042;POINT(1 2)')",
        CODE
    ));
    assert!(!text_names_srid(
        "INSERT INTO log (n) VALUES (910042)",
        CODE
    ));
}
