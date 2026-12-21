use nodedb_mem::EngineId;
use std::io::Write;

use super::super::row_memory::test_support::memory_of;
use super::*;

const BUDGET: usize = 4096;

fn memory() -> ScopedMemory {
    memory_of(BUDGET)
}

fn file_of(len: usize) -> tempfile::NamedTempFile {
    let mut file = tempfile::NamedTempFile::new().expect("create a temp file");
    file.write_all(&vec![b'x'; len]).expect("write the file");
    file.flush().expect("flush the file");
    file
}

async fn open(file: &tempfile::NamedTempFile) -> CopySourceFile {
    let path = file.path().to_str().expect("a UTF-8 temp path");
    CopySourceFile::open(path).await.expect("open the file")
}

#[tokio::test]
async fn a_read_holds_a_reservation_until_the_bytes_drop() {
    let memory = memory();
    let file = file_of(1000);
    let read = open(&file).await.read_all(&memory).await.expect("read");
    assert_eq!(read.bytes.len(), 1000);
    let budget = memory.governor().budget(EngineId::Query);
    assert_eq!(budget.allocated(), 1001);
    drop(read);
    assert_eq!(budget.allocated(), 0);
}

#[tokio::test]
async fn a_file_over_the_budget_is_refused_before_the_read() {
    let memory = memory();
    let file = file_of(BUDGET + 1);
    let error = open(&file)
        .await
        .read_all(&memory)
        .await
        .expect_err("over the budget");
    assert_eq!(error.sqlstate, "53200");
    let size = format!("{} bytes", BUDGET + 1);
    let limit = format!("limit: {BUDGET} bytes");
    assert!(error.message.contains(&size), "{}", error.message);
    assert!(error.message.contains(&limit), "{}", error.message);
    assert!(error.message.contains("split it"), "{}", error.message);
    assert_eq!(memory.governor().budget(EngineId::Query).allocated(), 0);
}

#[tokio::test]
async fn two_reads_share_one_bound() {
    let memory = memory();
    let file = file_of(BUDGET / 2 + 1);
    let first = open(&file).await.read_all(&memory).await.expect("first");
    let error = open(&file)
        .await
        .read_all(&memory)
        .await
        .expect_err("the second is over the shared budget");
    assert_eq!(error.sqlstate, "53200");
    drop(first);
    assert!(open(&file).await.read_all(&memory).await.is_ok());
}

#[tokio::test]
async fn a_file_that_grew_after_the_open_is_refused() {
    let memory = memory();
    let mut file = file_of(100);
    let mut source = open(&file).await;
    file.write_all(&[b'y'; 100]).expect("grow the file");
    file.flush().expect("flush the file");
    let error = source.read_all(&memory).await.expect_err("the file grew");
    assert_eq!(error.sqlstate, "54000");
    assert!(error.message.contains("grew"), "{}", error.message);
}

#[test]
fn a_file_over_the_size_cap_names_the_next_action() {
    let error = too_large("/data/x.csv", MAX_FILE_BYTES + 1);
    assert_eq!(error.sqlstate, "54000");
    assert!(error.message.contains("split it"), "{}", error.message);
}
