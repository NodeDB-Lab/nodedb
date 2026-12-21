use super::super::string_introspection::recognizes;
use super::introspection_prefix_write;

#[test]
fn push_routing_and_read_only_skip_comments_and_extra_whitespace() {
    let create = "/* c */ CREATE  OR\nREPLACE PUSH PROVIDER fcm WITH (service_account_json='x')";
    assert!(recognizes(create, &create.to_uppercase()));
    assert_eq!(
        introspection_prefix_write(create),
        Some("CREATE OR REPLACE PUSH PROVIDER")
    );
    let test = "-- c\nTEST  PUSH\tTO  TOKEN 'tok'";
    assert!(recognizes(test, &test.to_uppercase()));
    assert_eq!(introspection_prefix_write(test), Some("TEST PUSH"));
    let show = "/* c */ SHOW\nPUSH\tDEVICES";
    assert!(recognizes(show, &show.to_uppercase()));
    assert_eq!(introspection_prefix_write(show), None);
}
