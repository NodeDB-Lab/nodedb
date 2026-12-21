use super::*;
use pgwire::api::DefaultClient;
use pgwire::api::auth::ServerParameterProvider;

/// The custom provider used by BOTH startup paths must emit NodeDB's own
/// a libpq-parseable `server_version` and the PG-compat
/// `server_version_num` in the startup parameter set, on top of pgwire's
/// default fixed parameters.
#[test]
fn parameter_provider_advertises_server_version_num_and_nodedb_version() {
    let addr = "127.0.0.1:5432"
        .parse::<std::net::SocketAddr>()
        .expect("valid socket addr");
    let client: DefaultClient<()> = DefaultClient::new(addr, false);
    let provider = NodeDbParameterProvider::new();

    let params = provider
        .server_parameters(&client)
        .expect("provider must yield parameters");

    assert_eq!(
        params.get("server_version_num").map(String::as_str),
        Some(nodedb_types::pg_compat::PG_COMPAT_VERSION_NUM),
        "startup params must advertise server_version_num, got {params:?}"
    );
    assert_eq!(
        params.get("server_version").cloned(),
        Some(nodedb_types::pg_compat::server_version_string(
            crate::version::VERSION,
        )),
        "startup params must advertise a libpq-parseable server_version, got {params:?}"
    );
}
