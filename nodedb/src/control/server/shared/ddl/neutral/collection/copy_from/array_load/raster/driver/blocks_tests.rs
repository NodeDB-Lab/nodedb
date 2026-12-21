use nodedb_raster::{RasterLimits, TiffOpener};
use nodedb_raster_load::PixelWindow;

use super::super::super::fetch::memory::MemoryFetch;
use super::super::memory::OpenReservation;
use super::super::open::open_sources;
use super::*;
use crate::control::server::shared::ddl::neutral::collection::copy_from::row_memory::test_support::memory_of;

/// A budget far above any fixture.
fn roomy() -> OpenReservation {
    OpenReservation::new(memory_of(1 << 30))
}

/// A 64x48 cloud-optimised GeoTIFF in 16x16 tiles with two overviews
/// and an internal mask.
const COG: &[u8] = include_bytes!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../nodedb-raster/tests/fixtures/cog-mask.tif"
));

const LIMITS: RasterLimits = RasterLimits::new(1 << 20);

fn opener(object: u32) -> TiffOpener {
    TiffOpener::new().with_object(nodedb_raster::ObjectId(object))
}

#[tokio::test]
async fn a_cog_opens_in_one_round() {
    let fetch = MemoryFetch::new(vec![COG.to_vec(), COG.to_vec()]);
    let readers = open_sources(&fetch, &[opener(0), opener(1)], LIMITS, &mut roomy())
        .await
        .expect("opens");
    assert_eq!(readers.len(), 2);
    let calls = fetch.calls();
    assert_eq!(calls.len(), 1, "one round");
    assert_eq!(calls[0].len(), 2, "one request per source");
    assert_eq!(readers[0].header().width, 64);
}

#[tokio::test]
async fn a_window_fetches_only_its_tiles() {
    let fetch = MemoryFetch::new(vec![COG.to_vec()]);
    let readers = open_sources(&fetch, &[opener(0)], LIMITS, &mut roomy())
        .await
        .expect("opens");
    let opened = fetch.calls().len();
    let window = PixelWindow {
        col0: 16,
        row0: 16,
        col1: 32,
        row1: 32,
    };
    let reader = &readers[0];
    let wanted: Vec<u32> = (0..reader.block_count())
        .filter(|index| window.overlaps(&reader.block_window(*index).expect("window")))
        .collect();
    assert_eq!(wanted, vec![5], "one 16x16 tile of twelve");
    let expected = coalesce(reader.block_ranges(5).expect("ranges"), COALESCE_GAP);
    let readers = Arc::new(readers);
    let set = read_index(&readers, &fetch, 5).await.expect("reads");
    let calls = fetch.calls();
    assert_eq!(calls.len(), opened + 1);
    assert_eq!(calls[opened], expected);
    assert_eq!((set[0].window.col_off, set[0].window.row_off), (16, 16));
}

#[tokio::test]
async fn every_source_reads_the_same_block_in_lockstep() {
    let fetch = MemoryFetch::new(vec![COG.to_vec(), COG.to_vec()]);
    let readers = Arc::new(
        open_sources(&fetch, &[opener(0), opener(1)], LIMITS, &mut roomy())
            .await
            .expect("opens"),
    );
    let set = read_index(&readers, &fetch, 3).await.expect("reads");
    assert_eq!(set.len(), 2);
    assert_eq!(set[0].window, set[1].window);
    assert_eq!(set[0].bands, set[1].bands);
    assert_eq!(set[0].masks, set[1].masks);
    let objects: Vec<u32> = fetch
        .calls()
        .last()
        .expect("a block fetch")
        .iter()
        .map(|r| r.object.0)
        .collect();
    assert!(objects.contains(&0) && objects.contains(&1), "{objects:?}");
}

#[tokio::test]
async fn an_open_over_the_budget_is_refused_before_the_fetch() {
    let fetch = MemoryFetch::new(vec![COG.to_vec()]);
    let mut tight = OpenReservation::new(memory_of(16));
    let opened = open_sources(&fetch, &[opener(0)], LIMITS, &mut tight).await;
    assert!(matches!(opened, Err(DriveError::Memory { .. })));
    assert!(fetch.calls().is_empty());
}

#[tokio::test]
async fn a_set_reservation_covers_what_the_set_holds() {
    let fetch = MemoryFetch::new(vec![COG.to_vec()]);
    let readers = open_sources(&fetch, &[opener(0)], LIMITS, &mut roomy())
        .await
        .expect("opens");
    let needed = set_bytes(&readers, 5).expect("bound");
    // 16x16 tile, at least one band, at least one byte per sample.
    assert!(needed >= 2 * 16 * 16, "{needed}");
    let readers = Arc::new(readers);
    let memory = memory_of(needed as usize);
    let gate = SetGate::new(memory.clone());
    let set = read_reserved(&readers, &fetch, 5, &gate)
        .await
        .expect("fits");
    let budget = memory.governor().budget(nodedb_mem::EngineId::Query);
    assert_eq!(budget.allocated() as u64, needed);
    drop(set);
    assert_eq!(budget.allocated(), 0);
}

#[tokio::test]
async fn a_refused_set_reaches_the_load_as_a_memory_error() {
    let fetch = Arc::new(MemoryFetch::new(vec![COG.to_vec()]));
    let readers = Arc::new(
        open_sources(&*fetch, &[opener(0)], LIMITS, &mut roomy())
            .await
            .expect("opens"),
    );
    let (tx, mut rx) = mpsc::channel(BLOCK_QUEUE);
    let gate = SetGate::new(memory_of(16));
    produce_blocks(readers, fetch, vec![0, 1], tx, gate).await;
    let first = rx.recv().await.expect("the refusal");
    assert!(matches!(first, Err(DriveError::Memory { .. })));
    assert!(rx.recv().await.is_none(), "the producer stops");
}

#[test]
fn close_ranges_merge_and_slice_back() {
    let r = |object, start, end| ByteRange::new(nodedb_raster::ObjectId(object), start, end);
    let fetch = MemoryFetch::new(vec![(0u8..=255).collect()]);
    let answers = futures::executor::block_on(fetch_ranges(
        &fetch,
        &[
            r(0, 10, 12),
            r(0, 4, 4),
            r(0, 2, 5),
            r(0, 250, 300),
            r(1, 0, 3),
        ],
    ))
    .expect("reads");
    assert_eq!(
        answers,
        vec![
            Some(vec![10, 11]),
            Some(vec![]),
            Some(vec![2, 3, 4]),
            Some(vec![250, 251, 252, 253, 254, 255]),
            None
        ]
    );
    assert_eq!(fetch.calls().len(), 1);
    assert_eq!(fetch.calls()[0].len(), 2, "object 0 merges into one range");
}
