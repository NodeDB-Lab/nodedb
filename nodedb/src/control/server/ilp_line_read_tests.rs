use tokio::io::BufReader;

use super::read_bounded_ilp_line;

#[tokio::test]
async fn bounded_line_reader_rejects_before_copying_an_oversized_line() {
    let mut reader = BufReader::new(std::io::Cursor::new(b"12345\n".to_vec()));
    let mut line = Vec::new();

    let result = read_bounded_ilp_line(&mut reader, &mut line, 4).await;

    assert!(result.is_err());
    assert!(line.is_empty());
}

#[tokio::test]
async fn clean_eof_with_nothing_buffered_reports_no_line() {
    let mut reader = BufReader::new(std::io::Cursor::new(Vec::new()));
    let mut line = Vec::new();

    let read = read_bounded_ilp_line(&mut reader, &mut line, 64)
        .await
        .expect("EOF is not an error");

    assert!(!read);
}

#[tokio::test]
async fn final_unterminated_line_is_still_delivered() {
    let mut reader = BufReader::new(std::io::Cursor::new(b"cpu value=1i".to_vec()));
    let mut line = Vec::new();

    let read = read_bounded_ilp_line(&mut reader, &mut line, 64)
        .await
        .expect("an unterminated final line is not an error");

    assert!(read);
    assert_eq!(line, b"cpu value=1i");
}
