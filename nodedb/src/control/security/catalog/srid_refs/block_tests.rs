use super::*;

const CODE: u32 = 910_042;

/// The body names the code, and the same body with another code does not.
#[track_caller]
fn assert_names(statements: &str) {
    let body = format!("BEGIN {statements} END");
    parse_block(&body).unwrap_or_else(|e| panic!("`{body}` must parse: {e}"));
    assert_eq!(body_srid_use(&body, CODE), SridUse::Named, "{body}");
    assert_eq!(body_srid_use(&body, CODE + 1), SridUse::Absent, "{body}");
}

#[test]
fn a_declare_default_is_read() {
    assert_names("DECLARE g TEXT := ST_SetSRID(NEW.g, 910042);");
}

#[test]
fn an_assignment_is_read() {
    assert_names("NEW.g := ST_Transform(NEW.g, 910042);");
}

#[test]
fn an_if_condition_is_read() {
    assert_names("IF ST_X(ST_Transform(NEW.g, 910042)) > 0 THEN RETURN 1; END IF;");
}

#[test]
fn a_then_block_is_read() {
    assert_names("IF NEW.n > 0 THEN NEW.g := ST_SetSRID(NEW.g, 910042); END IF;");
}

#[test]
fn an_elsif_condition_is_read() {
    assert_names(
        "IF NEW.n > 0 THEN RETURN 1; \
         ELSIF ST_X(ST_Transform(NEW.g, 910042)) > 0 THEN RETURN 2; END IF;",
    );
}

#[test]
fn an_elsif_body_is_read() {
    assert_names(
        "IF NEW.n > 0 THEN RETURN 1; \
         ELSIF NEW.n < 0 THEN NEW.g := ST_SetSRID(NEW.g, 910042); END IF;",
    );
}

#[test]
fn an_else_block_is_read() {
    assert_names(
        "IF NEW.n > 0 THEN RETURN 1; \
         ELSE NEW.g := ST_SetSRID(NEW.g, 910042); END IF;",
    );
}

#[test]
fn a_loop_body_is_read() {
    assert_names("LOOP NEW.g := ST_SetSRID(NEW.g, 910042); BREAK; END LOOP;");
}

#[test]
fn a_while_condition_is_read() {
    assert_names("WHILE ST_X(ST_Transform(NEW.g, 910042)) > 0 LOOP BREAK; END LOOP;");
}

#[test]
fn a_while_body_is_read() {
    assert_names("WHILE i < 2 LOOP g := ST_SetSRID(g, 910042); END LOOP;");
}

#[test]
fn the_for_bounds_are_read() {
    assert_names("FOR i IN ST_X(ST_Transform(g, 910042))..9 LOOP BREAK; END LOOP;");
    assert_names("FOR i IN 1..ST_X(ST_Transform(g, 910042)) LOOP BREAK; END LOOP;");
}

#[test]
fn a_for_body_is_read() {
    assert_names("FOR i IN 1..3 LOOP g := ST_SetSRID(g, 910042); END LOOP;");
}

#[test]
fn a_return_expression_is_read() {
    assert_names("RETURN ST_Transform(g, 910042);");
}

#[test]
fn a_return_query_is_read() {
    assert_names("RETURN QUERY SELECT ST_Transform(g, 910042) FROM parcels;");
}

#[test]
fn a_raise_message_is_read() {
    assert_names("RAISE NOTICE ST_AsText(ST_Transform(g, 910042));");
}

#[test]
fn each_dml_statement_is_read() {
    assert_names("INSERT INTO logs (g) VALUES ('SRID=910042;POINT(0 0)');");
    assert_names("UPDATE logs SET g = ST_SetSRID(g, 910042) WHERE id = 'a';");
    assert_names("DELETE FROM logs WHERE ST_X(ST_Transform(g, 910042)) > 0;");
}

#[test]
fn an_exception_handler_is_read() {
    assert_names(
        "RETURN 1; EXCEPTION WHEN OTHERS THEN \
         INSERT INTO logs (g) VALUES (ST_SetSRID(ST_Point(1, 1), 910042));",
    );
}

/// A block nested two levels down is read as the top one is.
#[test]
fn a_nested_block_is_read() {
    assert_names(
        "FOR i IN 1..3 LOOP IF i > 1 THEN WHILE i < 9 LOOP \
         INSERT INTO logs (g) VALUES (ST_SetSRID(ST_Point(1, 1), 910042)); \
         END LOOP; END IF; END LOOP;",
    );
}

/// The strongest answer wins over a statement that comes after it.
#[test]
fn a_later_statement_does_not_hide_an_earlier_one() {
    assert_names("NEW.g := ST_SetSRID(NEW.g, 910042); NEW.n := 1; COMMIT;");
}

#[test]
fn statements_without_expressions_name_nothing() {
    let body = "BEGIN SAVEPOINT s; ROLLBACK TO s; RELEASE SAVEPOINT s; \
                LOOP CONTINUE; END LOOP; ROLLBACK; COMMIT; END";
    parse_block(body).expect("parses");
    assert_eq!(body_srid_use(body, CODE), SridUse::Absent);
}

#[test]
fn the_number_in_another_role_names_nothing() {
    let body = "BEGIN IF NEW.amount > 910042 THEN \
                INSERT INTO logs (n) VALUES (910042); END IF; END";
    assert_eq!(body_srid_use(body, CODE), SridUse::Absent);
}

/// A variable carries the code from one statement to the SRID argument of
/// another.
#[test]
fn a_code_in_a_variable_is_a_reference() {
    let body = "BEGIN DECLARE zone INT := 910042; NEW.g := ST_SetSRID(NEW.g, zone); END";
    assert_eq!(body_srid_use(body, CODE), SridUse::Unreadable);
    assert_eq!(body_srid_use(body, CODE + 1), SridUse::Absent);
}

/// A statement of the NodeDB dialect that the SQL parser does not take
/// counts only when it holds the code.
#[test]
fn a_statement_the_sql_parser_does_not_take_counts_when_it_holds_the_code() {
    let with = |code: &str| {
        format!("BEGIN INSERT INTO logs {{ id: NEW.id, g: ST_SetSRID(NEW.g, {code}) }}; END")
    };
    assert_eq!(body_srid_use(&with("910042"), CODE), SridUse::Unreadable);
    assert_eq!(body_srid_use(&with("4326"), CODE), SridUse::Absent);
}

/// A body that is no block is not read as one that names nothing.
#[test]
fn a_body_that_does_not_parse_is_unreadable_for_every_code() {
    for body in ["", "INSERT INTO logs (n) VALUES (1)", "BEGIN IF x THEN"] {
        assert_eq!(
            body_srid_use(body, CODE),
            SridUse::Unreadable,
            "`{body}` must not read as naming nothing"
        );
    }
}

/// The statement that reads the variable can be one the SQL parser does not take.
#[test]
fn a_code_in_a_variable_counts_for_an_unparsed_statement() {
    let body = |value: &str| {
        format!(
            "BEGIN DECLARE zone INT := 910042; \
             INSERT INTO logs {{ g: {value} }}; END"
        )
    };
    assert_eq!(
        body_srid_use(&body("ST_SetSRID(NEW.g, zone)"), CODE),
        SridUse::Unreadable
    );
    assert_eq!(
        body_srid_use(&body("ST_SetSRID(NEW.g, zone)"), CODE + 1),
        SridUse::Absent
    );
    assert_eq!(body_srid_use(&body("zone"), CODE), SridUse::Absent);
}
