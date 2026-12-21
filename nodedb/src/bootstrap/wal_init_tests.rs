use super::*;
use std::path::PathBuf;

/// The operator reading this line in the startup log must learn where the
/// WAL lives and both ways out — otherwise the only fix they can guess is
/// the wrong one (deleting the data directory).
#[test]
fn direct_io_message_names_the_directory_and_both_remedies() {
    let msg = direct_io_unsupported_message(&PathBuf::from("/srv/nodedb/data/wal"));
    assert!(msg.contains("/srv/nodedb/data/wal"), "{msg}");
    assert!(msg.contains("O_DIRECT"), "{msg}");
    assert!(msg.contains("NODEDB_WAL_DIRECT_IO=false"), "{msg}");
    assert!(msg.contains("direct_io = false"), "{msg}");
}

/// The unsupported-filesystem case is the only one that gets the
/// relocate-or-opt-out message; every other WAL failure keeps its own.
#[test]
fn only_direct_io_unsupported_is_translated() {
    let dir = PathBuf::from("/srv/nodedb/data/wal");

    let unsupported = wal_open_error(
        &dir,
        crate::Error::Wal(nodedb_wal::WalError::DirectIoUnsupported {
            path: dir.display().to_string(),
        }),
    );
    assert!(unsupported.to_string().contains("NODEDB_WAL_DIRECT_IO"));

    let other = wal_open_error(&dir, crate::Error::Wal(nodedb_wal::WalError::Sealed));
    assert!(!other.to_string().contains("NODEDB_WAL_DIRECT_IO"));
}
