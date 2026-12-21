use nodedb_types::Value;

use super::*;

fn column(len: usize) -> Vec<Value> {
    vec![Value::Integer(0); len]
}

#[test]
fn a_batch_counts_the_cells_of_its_columns() {
    let batch = ArrayPutBatch {
        dims: vec![column(3), column(3)],
        attrs: vec![column(3)],
    };
    assert_eq!(cell_count(&batch), 3);
}

#[test]
fn a_short_first_column_cannot_hide_a_long_one_from_the_cap() {
    let batch = ArrayPutBatch {
        dims: vec![column(1)],
        attrs: vec![column(500)],
    };
    assert_eq!(cell_count(&batch), 500);
}

#[test]
fn a_batch_without_columns_counts_no_cells() {
    let batch = ArrayPutBatch {
        dims: vec![],
        attrs: vec![],
    };
    assert_eq!(cell_count(&batch), 0);
}
