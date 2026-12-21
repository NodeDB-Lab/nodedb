use super::*;
use nodedb_raster::ObjectId;

#[tokio::test]
async fn reads_clip_at_the_end_of_the_file() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("a.bin");
    std::fs::write(&path, [1u8, 2, 3, 4, 5]).expect("write");
    let local = LocalFile::new(std::fs::File::open(&path).expect("open"), "a.bin");
    let r = |start, end| ByteRange::new(ObjectId(0), start, end);
    let got = local
        .fetch(&[r(1, 3), r(3, 9), r(7, 9)])
        .await
        .expect("reads");
    assert_eq!(got, vec![Some(vec![2, 3]), Some(vec![4, 5]), Some(vec![])]);
}
