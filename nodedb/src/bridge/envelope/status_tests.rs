use super::*;

#[test]
fn priority_ordering() {
    assert!(Priority::Background < Priority::Normal);
    assert!(Priority::Normal < Priority::High);
    assert!(Priority::High < Priority::Critical);
}
