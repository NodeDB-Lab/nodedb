use super::*;

#[test]
fn tier_properties() {
    assert!(StorageTier::L0Ram.is_memory_resident());
    assert!(!StorageTier::L0Ram.uses_mmap());
    assert!(!StorageTier::L0Ram.is_remote());

    assert!(!StorageTier::L1Nvme.is_memory_resident());
    assert!(StorageTier::L1Nvme.uses_mmap());
    assert!(!StorageTier::L1Nvme.is_remote());

    assert!(!StorageTier::L2Remote.is_memory_resident());
    assert!(!StorageTier::L2Remote.uses_mmap());
    assert!(StorageTier::L2Remote.is_remote());
}
