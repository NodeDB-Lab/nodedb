use super::*;

#[test]
fn registry_lifecycle() {
    let mut reg = DictionaryRegistry::new();
    assert!(reg.is_empty());

    let dict = LogDictionary {
        name: "nginx".into(),
        data: Arc::from(vec![0u8; 64].as_slice()),
        id: 1,
    };
    reg.register(dict).unwrap();
    assert_eq!(reg.len(), 1);
    assert!(reg.get_by_id(1).is_some());
    assert!(reg.get_by_name("nginx").is_some());
    assert!(reg.get_by_name("unknown").is_none());
}

#[test]
fn duplicate_id_rejected() {
    let mut reg = DictionaryRegistry::new();
    let dict1 = LogDictionary {
        name: "a".into(),
        data: Arc::from(vec![0u8; 32].as_slice()),
        id: 1,
    };
    let dict2 = LogDictionary {
        name: "b".into(),
        data: Arc::from(vec![0u8; 32].as_slice()),
        id: 1,
    };
    reg.register(dict1).unwrap();
    assert!(reg.register(dict2).is_err());
}

#[test]
fn compress_decompress_no_dict() {
    let reg = DictionaryRegistry::new();
    let data = b"2024-01-15 12:00:00 INFO request completed in 42ms";
    let block = compress_log(data, None, 3).unwrap();
    let decompressed = decompress_log(&block, &reg).unwrap();
    assert_eq!(&decompressed, data);
}

#[test]
fn compress_decompress_with_dict() {
    // Train a trivial dictionary from repeated log patterns.
    let training_data: Vec<u8> = (0..100)
        .flat_map(|i| format!("2024-01-15 12:{i:02}:00 INFO request completed\n").into_bytes())
        .collect();
    // Use training data as "dictionary" — in production this would be zstd-trained.
    let dict = LogDictionary {
        name: "test".into(),
        data: Arc::from(training_data.as_slice()),
        id: 42,
    };

    let mut reg = DictionaryRegistry::new();
    reg.register(dict.clone()).unwrap();

    let log_line = b"2024-01-15 12:30:00 INFO request completed";
    let block = compress_log(log_line, Some(&dict), 3).unwrap();
    let decompressed = decompress_log(&block, &reg).unwrap();
    assert_eq!(&decompressed, log_line);
}

#[test]
fn repeated_logs_compress_well() {
    let log_lines: Vec<u8> = (0..1000)
        .flat_map(|i| {
            format!(
                "{{\"ts\":\"2024-01-15T12:{:02}:{:02}Z\",\"level\":\"INFO\",\"msg\":\"request\",\"latency_ms\":{}}}\n",
                i / 60 % 60,
                i % 60,
                i % 100
            )
            .into_bytes()
        })
        .collect();

    let block = compress_log(&log_lines, None, 3).unwrap();
    let ratio = log_lines.len() as f64 / (block.len() - BLOCK_HEADER_SIZE) as f64;
    assert!(
        ratio > 3.0,
        "expected >3x compression for repetitive logs, got {ratio:.1}x"
    );
}

#[test]
fn invalid_block_errors() {
    let reg = DictionaryRegistry::new();

    // Too small.
    assert!(matches!(
        decompress_log(&[0; 5], &reg),
        Err(LogCompressError::BlockTooSmall)
    ));

    // Invalid magic.
    let mut block = [0u8; 10];
    block[0..2].copy_from_slice(b"XX");
    assert!(matches!(
        decompress_log(&block, &reg),
        Err(LogCompressError::InvalidMagic)
    ));
}

#[test]
fn missing_dictionary_error() {
    let reg = DictionaryRegistry::new();
    // Block claiming dict_id=99 which doesn't exist.
    let mut block = Vec::new();
    block.extend_from_slice(&BLOCK_MAGIC);
    block.extend_from_slice(&99u32.to_le_bytes());
    block.extend_from_slice(&0u32.to_le_bytes());
    assert!(matches!(
        decompress_log(&block, &reg),
        Err(LogCompressError::DictionaryNotFound { id: 99 })
    ));
}

#[test]
fn rejects_raw_len_exceeding_cap() {
    let reg = DictionaryRegistry::new();
    let mut block = Vec::new();
    block.extend_from_slice(&BLOCK_MAGIC);
    block.extend_from_slice(&0u32.to_le_bytes());
    block.extend_from_slice(&(16u32 * 1024 * 1024 + 1).to_le_bytes());
    assert!(matches!(
        decompress_log(&block, &reg),
        Err(LogCompressError::SizeMismatch {
            expected: 16_777_216,
            actual: 16_777_217,
        })
    ));
}
