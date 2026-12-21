use super::*;

#[test]
fn relative_and_traversal_paths_are_refused() {
    assert_eq!(
        validate_path("data/x.csv", "COPY")
            .expect_err("relative")
            .sqlstate,
        "42601"
    );
    assert_eq!(
        validate_path("/tmp/../etc/passwd", "COPY")
            .expect_err("traversal")
            .sqlstate,
        "42501"
    );
    assert!(validate_path("/srv/data/x.csv", "COPY").is_ok());
}
