use super::*;

#[test]
fn parse_kafka_config() {
    let params = vec![
        ("DELIVERY".into(), "kafka".into()),
        ("BROKERS".into(), "kafka1:9092,kafka2:9092".into()),
        ("TOPIC".into(), "orders_cdc".into()),
        ("FORMAT".into(), "avro".into()),
        ("TRANSACTIONAL".into(), "true".into()),
    ];
    let config = KafkaDeliveryConfig::from_with_params(&params).unwrap();
    assert!(config.enabled);
    assert_eq!(config.brokers, "kafka1:9092,kafka2:9092");
    assert_eq!(config.topic, "orders_cdc");
    assert_eq!(config.format, KafkaFormat::Avro);
    assert!(config.transactional);
}

#[test]
fn returns_none_for_non_kafka_delivery() {
    let params = vec![
        ("DELIVERY".into(), "webhook".into()),
        ("URL".into(), "https://example.com".into()),
    ];
    assert!(KafkaDeliveryConfig::from_with_params(&params).is_none());
}

#[test]
fn returns_none_for_missing_brokers() {
    let params = vec![
        ("DELIVERY".into(), "kafka".into()),
        ("TOPIC".into(), "t".into()),
    ];
    assert!(KafkaDeliveryConfig::from_with_params(&params).is_none());
}

#[test]
fn default_format_is_json() {
    let params = vec![
        ("DELIVERY".into(), "kafka".into()),
        ("BROKERS".into(), "localhost:9092".into()),
        ("TOPIC".into(), "t".into()),
    ];
    let config = KafkaDeliveryConfig::from_with_params(&params).unwrap();
    assert_eq!(config.format, KafkaFormat::Json);
    assert!(!config.transactional);
}
