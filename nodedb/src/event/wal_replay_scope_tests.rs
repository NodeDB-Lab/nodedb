use super::*;

#[test]
fn a_client_transaction_redo_fires_deferred_document_rows_only() {
    let sources = RowSources::committed_redo(EventSource::User);
    assert_eq!(sources.document, EventSource::Deferred);
    assert_eq!(sources.other, EventSource::User);
}

#[test]
fn a_restore_redo_keeps_restore_for_every_row() {
    let sources = RowSources::committed_redo(EventSource::Restore);
    assert_eq!(sources, RowSources::uniform(EventSource::Restore));
}
