use super::*;

const PIN: &str = "9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08";

fn tls() -> MirrorTlsPaths {
    MirrorTlsPaths {
        cert: "c".into(),
        key: "k".into(),
        ca: "a".into(),
    }
}

fn client(spki: &str, databases: &[&str]) -> MirrorClientSettings {
    MirrorClientSettings {
        spki: spki.to_string(),
        databases: databases.iter().map(ToString::to_string).collect(),
    }
}

fn listening() -> MirrorSettings {
    let mut clients = BTreeMap::new();
    clients.insert("dr".to_string(), client(PIN, &["orders"]));
    MirrorSettings {
        cluster_name: Some("prod".to_string()),
        listen: Some(SocketAddr::from(([127, 0, 0, 1], 9500))),
        tls: Some(tls()),
        clients,
        sources: BTreeMap::new(),
    }
}

#[test]
fn an_empty_section_serves_nothing_and_is_valid() {
    assert!(MirrorSettings::default().validate().is_ok());
}

#[test]
fn a_complete_listener_is_valid_and_parses_its_pin() {
    let settings = listening();
    settings.validate().expect("valid");
    let clients = settings.allowed_clients().expect("clients");
    assert_eq!(clients[0].name, "dr");
    assert_eq!(clients[0].spki[0], 0x9f);
    assert_eq!(clients[0].spki[31], 0x08);
}

#[test]
fn a_listener_with_no_tls_is_refused() {
    let settings = MirrorSettings {
        tls: None,
        ..listening()
    };
    assert!(settings.validate().is_err());
}

#[test]
fn a_listener_with_no_cluster_name_is_refused() {
    let settings = MirrorSettings {
        cluster_name: None,
        ..listening()
    };
    assert!(settings.validate().is_err());
}

#[test]
fn a_listener_with_no_client_is_refused() {
    let settings = MirrorSettings {
        clients: BTreeMap::new(),
        ..listening()
    };
    assert!(settings.validate().is_err());
}

#[test]
fn a_malformed_pin_is_refused() {
    let bad_pins = [
        String::new(),
        "abc".to_string(),
        "zz".repeat(32),
        "é".repeat(32),
    ];
    for bad in &bad_pins {
        let mut settings = listening();
        settings
            .clients
            .insert("dr".to_string(), client(bad, &["orders"]));
        assert!(settings.validate().is_err(), "{bad:?}");
    }
}

#[test]
fn a_client_with_no_database_is_refused() {
    let mut settings = listening();
    settings.clients.insert("dr".to_string(), client(PIN, &[]));
    assert!(settings.validate().is_err());
}

#[test]
fn one_key_cannot_name_two_clients() {
    let mut settings = listening();
    settings
        .clients
        .insert("other".to_string(), client(PIN, &["payroll"]));
    assert!(settings.validate().is_err());
}

#[test]
fn a_signed_pair_is_not_a_hex_byte() {
    let signed = format!("+a{}", &PIN[2..]);
    assert!(parse_spki("prod", &signed).is_err());
    assert_eq!(parse_spki("prod", PIN).expect("valid pin")[0], 0x9f);
}

#[test]
fn a_source_with_no_seed_is_refused() {
    let mut settings = MirrorSettings::default();
    settings.sources.insert(
        "prod".to_string(),
        MirrorSourceSettings {
            seeds: Vec::new(),
            server_name: "nodedb".to_string(),
            tls: tls(),
        },
    );
    assert!(settings.validate().is_err());
}
