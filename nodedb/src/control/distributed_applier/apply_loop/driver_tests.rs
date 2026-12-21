use super::*;
use crate::control::startup::{StartupPhase, StartupSequencer};
use crate::types::{DatabaseId, Lsn, TenantId, VShardId};
use crate::wal::WalManager;
use crate::wal::manager::NO_APPLY_KEY;

/// The ledger is read only once the data plane replay phase is reached.
/// A record boot cancels before then never counts as applied, so its
/// entry applies again when it is delivered.
#[tokio::test]
async fn the_ledger_waits_for_the_boot_cancels() {
    const KEY: u64 = 0xCA9C;
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = Arc::new(WalManager::open_for_testing(&dir.path().join("w.wal")).expect("wal"));
    let (t, v, d) = (TenantId::new(1), VShardId::new(0), DatabaseId::DEFAULT);
    let lsn = wal
        .appender(KEY)
        .with_event_source(crate::event::EventSource::User)
        .append_put(t, v, d, b"row")
        .expect("append");
    wal.sync().expect("sync");

    let (sequencer, startup) = StartupSequencer::new();
    let replay = sequencer.register_gate(StartupPhase::DataPlaneReplay, "data-plane-replay");
    let _hold = sequencer.register_gate(StartupPhase::RaftMetadataReplay, "hold");
    let reader = {
        let (startup, wal) = (Arc::clone(&startup), Arc::clone(&wal));
        tokio::spawn(async move { recover_ledger(&startup, &wal).await })
    };
    tokio::task::yield_now().await;
    assert!(
        !reader.is_finished(),
        "the ledger waits for the replay phase"
    );

    // Boot cancels the record its replay refused, with no proposal key,
    // then ends the replay phase.
    wal.appender(NO_APPLY_KEY)
        .append_write_aborted(t, v, d, Lsn::new(lsn.as_u64()))
        .expect("cancel");
    wal.sync().expect("sync");
    replay.fire();

    let ledger = reader.await.expect("reader").expect("ledger");
    assert!(
        ledger.prior(KEY).is_none(),
        "a cancelled record is not applied"
    );
}
