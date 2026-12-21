use super::*;

#[test]
fn fault_names_the_failed_images() {
    assert_eq!(ImageFault::of(false, false), None);
    assert_eq!(ImageFault::of(true, false), Some(ImageFault::New));
    assert_eq!(ImageFault::of(false, true), Some(ImageFault::Old));
    assert_eq!(ImageFault::of(true, true), Some(ImageFault::Both));
}
