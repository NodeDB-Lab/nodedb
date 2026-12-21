use super::*;

const SMALL: CdcParams = CdcParams {
    min: 64,
    max: 1024,
    mask_bits: 7,
};

fn noise(len: usize, seed: u64) -> Vec<u8> {
    let mut state = seed | 1;
    (0..len)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (state >> 24) as u8
        })
        .collect()
}

fn pieces<'a>(data: &'a [u8], ranges: &[Range<usize>]) -> Vec<&'a [u8]> {
    ranges.iter().map(|r| &data[r.clone()]).collect()
}

#[test]
fn ranges_cover_the_image_within_bounds() {
    let data = noise(50_000, 7);
    let ranges = cut_ranges(&data, SMALL);
    assert_eq!(ranges.first().unwrap().start, 0);
    assert_eq!(ranges.last().unwrap().end, data.len());
    for pair in ranges.windows(2) {
        assert_eq!(pair[0].end, pair[1].start);
    }
    let (last, body) = ranges.split_last().unwrap();
    assert!(
        body.iter()
            .all(|r| r.len() > SMALL.min && r.len() <= SMALL.max)
    );
    assert!(last.len() <= SMALL.max);
    assert!(ranges.len() > 20, "{} chunks", ranges.len());
}

#[test]
fn an_empty_image_is_one_empty_chunk() {
    let ranges = cut_ranges(&[], SMALL);
    assert_eq!(ranges.len(), 1);
    assert_eq!(ranges[0], 0..0);
}

#[test]
fn inserted_bytes_leave_later_chunks_unchanged() {
    let data = noise(40_000, 11);
    let mut shifted = data.clone();
    shifted.splice(5_000..5_000, noise(333, 99));
    let before = pieces(&data, &cut_ranges(&data, SMALL));
    let after = pieces(&shifted, &cut_ranges(&shifted, SMALL));
    let shared = after.iter().filter(|chunk| before.contains(chunk)).count();
    assert!(
        shared + 4 >= before.len(),
        "{shared} of {} chunks survive an insertion",
        before.len()
    );
}

#[test]
fn invalid_bounds_are_refused() {
    assert!(CdcParams::DEFAULT.validate().is_ok());
    for bad in [
        CdcParams { min: 0, ..SMALL },
        CdcParams { min: 2048, ..SMALL },
        CdcParams {
            max: MAX_CHUNK_BYTES + 1,
            ..SMALL
        },
        CdcParams {
            mask_bits: 0,
            ..SMALL
        },
        CdcParams {
            mask_bits: 64,
            ..SMALL
        },
    ] {
        assert!(bad.validate().is_err(), "{bad:?}");
    }
}
