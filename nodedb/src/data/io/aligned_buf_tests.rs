use super::*;

#[test]
fn allocation_is_aligned() {
    let buf = AlignedBuf::new(1).unwrap();
    assert_eq!(buf.as_ptr() as usize % ALIGNMENT, 0);
    assert!(buf.capacity() >= ALIGNMENT);
}

#[test]
fn capacity_rounds_up() {
    let buf = AlignedBuf::new(5000).unwrap();
    assert_eq!(buf.capacity(), 8192); // 5000 rounds up to 8192
}

#[test]
fn write_and_read() {
    let mut buf = AlignedBuf::new(4096).unwrap();
    let data = b"hello io_uring";
    unsafe {
        std::ptr::copy_nonoverlapping(data.as_ptr(), buf.as_mut_ptr(), data.len());
        let slice = buf.as_slice(data.len());
        assert_eq!(slice, data);
    }
}

#[test]
fn to_vec_copies() {
    let mut buf = AlignedBuf::new(4096).unwrap();
    let data = b"test data";
    unsafe {
        std::ptr::copy_nonoverlapping(data.as_ptr(), buf.as_mut_ptr(), data.len());
        let v = buf.to_vec(data.len());
        assert_eq!(v, data);
    }
}

#[test]
fn rejects_usize_max_overflow() {
    let err = AlignedBuf::new(usize::MAX).err().unwrap();
    assert_eq!(err.kind(), std::io::ErrorKind::InvalidInput);
    let err_near = AlignedBuf::new(usize::MAX - ALIGNMENT + 2).err().unwrap();
    assert_eq!(err_near.kind(), std::io::ErrorKind::InvalidInput);
}
