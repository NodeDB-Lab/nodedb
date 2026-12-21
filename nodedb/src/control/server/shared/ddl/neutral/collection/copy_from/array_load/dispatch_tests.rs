use super::*;

#[test]
fn a_row_refusal_names_the_row_and_zero_committed() {
    let e = refuse_row(RowError::new(1000, "22P02", "bad value".into()), "CSV");
    assert_eq!(e.sqlstate, "22P02");
    assert_eq!(
        e.message,
        "COPY: CSV row 1000: bad value (0 rows committed)"
    );
}

#[test]
fn an_endless_record_is_refused_with_54000() {
    let refusal = MemError::BudgetExhausted {
        engine: nodedb_mem::EngineId::Array,
        requested: 300,
        available: 200,
        limit: 1000,
    };
    let e = record_over_cap(300, &refusal, 7, "CSV");
    assert_eq!(e.sqlstate, "54000");
    assert!(
        e.message.starts_with("COPY: CSV row 7: 300 bytes"),
        "{}",
        e.message
    );
    assert!(e.message.contains("limit: 1000 bytes"), "{}", e.message);
    assert!(e.message.ends_with("(0 rows committed)"), "{}", e.message);
}
