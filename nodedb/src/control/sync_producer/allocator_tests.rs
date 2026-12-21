use std::sync::Arc;
use std::sync::atomic::AtomicU64;

use super::*;

/// In-memory persist for tests.
struct MemPersist {
    last: std::sync::Mutex<Option<u64>>,
    calls: AtomicU64,
}

impl MemPersist {
    fn new() -> Self {
        Self {
            last: std::sync::Mutex::new(None),
            calls: AtomicU64::new(0),
        }
    }

    fn last(&self) -> Option<u64> {
        *self.last.lock().unwrap()
    }

    fn calls(&self) -> u64 {
        self.calls.load(Ordering::Acquire)
    }
}

impl ProducerHwmPersist for MemPersist {
    fn checkpoint(&self, hwm: u64) -> crate::Result<()> {
        *self.last.lock().unwrap() = Some(hwm);
        self.calls.fetch_add(1, Ordering::AcqRel);
        Ok(())
    }

    fn load(&self) -> crate::Result<u64> {
        Ok(self.last().unwrap_or(0))
    }
}

#[test]
fn first_alloc_returns_one() {
    let a = ProducerIdAllocator::new();
    assert_eq!(a.alloc_one().unwrap(), 1);
    assert_eq!(a.current_hwm(), 1);
}

#[test]
fn monotonic_10k() {
    let a = ProducerIdAllocator::new();
    let mut prev = 0u64;
    for _ in 0..10_000 {
        let id = a.alloc_one().unwrap();
        assert!(id > prev, "expected monotonic, got {prev} then {id}");
        prev = id;
    }
    assert_eq!(a.current_hwm(), 10_000);
}

#[test]
fn restart_survives_hwm() {
    let a = ProducerIdAllocator::from_persisted_hwm(5000);
    assert_eq!(a.alloc_one().unwrap(), 5001);
    assert_eq!(a.current_hwm(), 5001);
}

#[test]
fn concurrent_16x1000_unique() {
    let a = Arc::new(ProducerIdAllocator::new());
    let mut handles = Vec::with_capacity(16);
    for _ in 0..16 {
        let r = a.clone();
        handles.push(std::thread::spawn(move || {
            let mut local = Vec::with_capacity(1000);
            for _ in 0..1000 {
                local.push(r.alloc_one().unwrap());
            }
            local
        }));
    }
    let mut all = Vec::with_capacity(16_000);
    for h in handles {
        all.extend(h.join().unwrap());
    }
    all.sort_unstable();
    all.dedup();
    assert_eq!(all.len(), 16_000, "expected 16000 unique producer-ids");
    assert!(a.current_hwm() >= 16_000);
}

#[test]
fn flush_threshold_ops() {
    let a = ProducerIdAllocator::new();
    assert!(!a.should_flush());
    for _ in 0..(PRODUCER_FLUSH_OPS_THRESHOLD - 1) {
        a.alloc_one().unwrap();
    }
    assert!(!a.should_flush(), "below threshold");
    a.alloc_one().unwrap();
    assert!(a.should_flush(), "at threshold");
    let p = MemPersist::new();
    a.flush(&p).unwrap();
    assert_eq!(p.calls(), 1);
    assert_eq!(p.last(), Some(PRODUCER_FLUSH_OPS_THRESHOLD));
    assert!(!a.should_flush(), "post-flush");
}

#[test]
fn flush_threshold_elapsed() {
    let a = ProducerIdAllocator::new();
    a.alloc_one().unwrap();
    assert!(!a.should_flush());
    a.rewind_flush_clock(PRODUCER_FLUSH_ELAPSED_THRESHOLD * 2);
    assert!(a.should_flush(), "rewound clock fires elapsed");
    let p = MemPersist::new();
    a.flush(&p).unwrap();
    assert!(!a.should_flush(), "post-flush resets clock");
}

#[test]
fn restore_hwm_never_lowers() {
    let a = ProducerIdAllocator::from_persisted_hwm(100);
    a.restore_hwm(50).unwrap();
    assert_eq!(a.current_hwm(), 100);
    a.restore_hwm(200).unwrap();
    assert_eq!(a.current_hwm(), 200);
}
