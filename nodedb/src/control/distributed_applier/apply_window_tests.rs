use super::*;

#[test]
fn a_full_group_refuses_while_another_group_admits() {
    let window = ApplyWindow::new(4);
    assert!(window.try_admit(1, 3));
    assert!(!window.try_admit(1, 2), "group 1 would pass its bound");
    assert!(window.try_admit(2, 4), "group 2 keeps its own window");
    window.release(1, 1);
    assert!(window.try_admit(1, 2));
    assert_eq!(window.outstanding(1), 4);
}

#[test]
fn an_empty_group_takes_a_batch_longer_than_the_limit() {
    let window = ApplyWindow::new(2);
    assert!(window.try_admit(7, 5));
    assert!(!window.try_admit(7, 1));
}
