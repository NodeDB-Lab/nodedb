use super::*;

const KEY: &str = "\n[backup_encryption]\nkey_path = \"/k\"\n";
const ROOT: &str = "\n[backup_storage]\nlocal_root = \"/srv/backups\"\n";

fn parse(raw: &str) -> ServerConfig {
    toml::from_str(raw).expect("deserialize")
}

fn entry(target: &str, cron: &str, keep: u64) -> String {
    format!(
        "[[backup.schedule]]\ndatabase = \"sales\"\ntarget = \"{target}\"\n\
         cron = \"{cron}\"\nkeep = {keep}\n"
    )
}

fn error(raw: &str) -> String {
    match parse(raw).validate() {
        Err(crate::Error::Config { detail }) => detail,
        other => panic!("expected a config error, got {other:?}"),
    }
}

#[test]
fn a_valid_schedule_parses() {
    let raw = format!("{}{KEY}{ROOT}", entry("s3://b/nightly/", "0 3 * * *", 7));
    let cfg = parse(&raw);
    cfg.validate().expect("valid schedule");
    let schedule = &cfg.backup.schedule[0];
    assert_eq!(schedule.keep, 7);
    assert_eq!(schedule.target_prefix(), "s3://b/nightly");
    assert_eq!(schedule.job_name(), "backup:sales:s3://b/nightly");
    let local = format!(
        "{}{KEY}{ROOT}",
        entry("file:///srv/backups/sales", "* * * * *", 1)
    );
    parse(&local)
        .validate()
        .expect("file target inside the root");
}

#[test]
fn the_incarnation_follows_database_target_and_cron_only() {
    let base = BackupScheduleSettings {
        database: "sales".into(),
        target: "s3://b/p".into(),
        cron: "0 3 * * *".into(),
        keep: 2,
    };
    let same = BackupScheduleSettings {
        target: "s3://b/p/".into(),
        keep: 9,
        ..base.clone()
    };
    assert_eq!(base.incarnation(), same.incarnation());
    let recron = BackupScheduleSettings {
        cron: "0 4 * * *".into(),
        ..base.clone()
    };
    assert_ne!(base.incarnation(), recron.incarnation());
}

#[test]
fn no_schedule_needs_nothing() {
    ServerConfig::default().validate().expect("no schedule");
}

#[test]
fn invalid_schedules_are_config_errors() {
    let s3 = "s3://b/p";
    assert!(error(&entry(s3, "0 3 * * *", 1)).contains("[backup_encryption]"));
    assert!(error(&format!("{}{KEY}", entry(s3, "0 3 * * *", 0))).contains("keep"));
    assert!(error(&format!("{}{KEY}", entry(s3, "bad", 1))).contains("cron"));
    assert!(error(&format!("{}{KEY}", entry("s3://b", "0 3 * * *", 1))).contains("target"));
    assert!(error(&format!("{}{KEY}", entry("ftp://x/y", "0 3 * * *", 1))).contains("target"));
    let no_root = format!("{}{KEY}", entry("file:///srv/backups/x", "0 3 * * *", 1));
    assert!(error(&no_root).contains("local_root"));
    let outside = format!("{}{KEY}{ROOT}", entry("file:///etc/x", "0 3 * * *", 1));
    assert!(error(&outside).contains("inside"));
    let twice = format!(
        "{}{}{KEY}",
        entry(s3, "0 3 * * *", 1),
        entry("s3://b/p/", "0 4 * * *", 2)
    );
    assert!(error(&twice).contains("repeats"));
}

#[test]
fn unknown_schedule_field_rejected() {
    let raw = format!("{}retain = 3\n", entry("s3://b/p", "0 3 * * *", 1));
    assert!(toml::from_str::<ServerConfig>(&raw).is_err());
}
