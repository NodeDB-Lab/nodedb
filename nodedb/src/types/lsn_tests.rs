use super::*;

#[test]
fn lsn_ordering() {
    let a = Lsn::new(1);
    let b = Lsn::new(2);
    assert!(a < b);
    assert_eq!(a.next(), b);
}

#[test]
fn lsn_generator_monotonic() {
    let generator = LsnGenerator::new(0);
    let a = generator.next();
    let b = generator.next();
    let c = generator.next();
    assert_eq!(a, Lsn::new(1));
    assert_eq!(b, Lsn::new(2));
    assert_eq!(c, Lsn::new(3));
    assert_eq!(generator.current(), Lsn::new(3));
}

#[test]
fn lsn_display() {
    assert_eq!(Lsn::new(42).to_string(), "lsn:42");
}

#[test]
fn lsn_zero() {
    assert_eq!(Lsn::ZERO.as_u64(), 0);
}
