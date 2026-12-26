// SPDX-License-Identifier: BUSL-1.1

//! Alert rule metadata operations for the system catalog.

use super::types::{ALERT_RULES, SystemCatalog, catalog_err};
use crate::event::alert::types::AlertDef;
use redb::{ReadableDatabase, ReadableTable};

impl SystemCatalog {
    /// Store an alert rule definition.
    ///
    /// Key format: `(database_id, "{tenant_id}:{alert_name}")`.
    pub fn put_alert_rule(&self, def: &AlertDef) -> crate::Result<()> {
        let inner_key = alert_key(def.tenant_id, &def.name);
        let bytes =
            zerompk::to_msgpack_vec(def).map_err(|e| catalog_err("serialize alert rule", e))?;
        let write_txn = self
            .db
            .begin_write()
            .map_err(|e| catalog_err("write txn", e))?;
        {
            let mut table = write_txn
                .open_table(ALERT_RULES)
                .map_err(|e| catalog_err("open alert_rules", e))?;
            table
                .insert((def.database_id, inner_key.as_str()), bytes.as_slice())
                .map_err(|e| catalog_err("insert alert rule", e))?;
        }
        write_txn.commit().map_err(|e| catalog_err("commit", e))
    }

    /// Delete an alert rule. Returns true if it existed.
    pub fn delete_alert_rule(
        &self,
        database_id: u64,
        tenant_id: u64,
        name: &str,
    ) -> crate::Result<bool> {
        let inner_key = alert_key(tenant_id, name);
        let write_txn = self
            .db
            .begin_write()
            .map_err(|e| catalog_err("write txn", e))?;
        let existed;
        {
            let mut table = write_txn
                .open_table(ALERT_RULES)
                .map_err(|e| catalog_err("open alert_rules", e))?;
            existed = table
                .remove((database_id, inner_key.as_str()))
                .map_err(|e| catalog_err("delete alert rule", e))?
                .is_some();
        }
        write_txn.commit().map_err(|e| catalog_err("commit", e))?;
        Ok(existed)
    }

    /// Read one alert rule. `None` when no such rule is stored.
    pub fn get_alert_rule(
        &self,
        database_id: u64,
        tenant_id: u64,
        name: &str,
    ) -> crate::Result<Option<AlertDef>> {
        let inner_key = alert_key(tenant_id, name);
        let read_txn = self
            .db
            .begin_read()
            .map_err(|e| catalog_err("read txn", e))?;
        let table = read_txn
            .open_table(ALERT_RULES)
            .map_err(|e| catalog_err("open alert_rules", e))?;
        table
            .get((database_id, inner_key.as_str()))
            .map_err(|e| catalog_err("get alert rule", e))?
            .map(|value| zerompk::from_msgpack(value.value()))
            .transpose()
            .map_err(|e| catalog_err("deser alert rule", e))
    }

    /// Load every alert rule of one database, across every tenant.
    ///
    /// The compound key leads with `database_id`, so the scan is bounded to
    /// the database's own rows.
    pub fn load_alert_rules_in_database(&self, database_id: u64) -> crate::Result<Vec<AlertDef>> {
        let read_txn = self
            .db
            .begin_read()
            .map_err(|e| catalog_err("read txn", e))?;
        let table = read_txn
            .open_table(ALERT_RULES)
            .map_err(|e| catalog_err("open alert_rules", e))?;

        let mut rules = Vec::new();
        for entry in table
            .range((database_id, "")..(database_id + 1, ""))
            .map_err(|e| catalog_err("range alert_rules", e))?
        {
            let (_key, value) = entry.map_err(|e| catalog_err("read alert rule", e))?;
            let def: AlertDef = zerompk::from_msgpack(value.value())
                .map_err(|e| catalog_err("deser alert rule", e))?;
            rules.push(def);
        }
        Ok(rules)
    }

    /// Load all alert rules (all databases, all tenants). Each returned
    /// def carries its own `database_id`.
    pub fn load_all_alert_rules(&self) -> crate::Result<Vec<AlertDef>> {
        let read_txn = self
            .db
            .begin_read()
            .map_err(|e| catalog_err("read txn", e))?;
        let table = read_txn
            .open_table(ALERT_RULES)
            .map_err(|e| catalog_err("open alert_rules", e))?;

        let mut rules = Vec::new();
        let mut range = table
            .range(..)
            .map_err(|e| catalog_err("range alert_rules", e))?;
        for entry in &mut range {
            let (_key, value) = entry.map_err(|e| catalog_err("read alert rule", e))?;
            let def = zerompk::from_msgpack::<AlertDef>(value.value())
                .map_err(|e| catalog_err("deserialize alert rule", e))?;
            rules.push(def);
        }
        Ok(rules)
    }
}

fn alert_key(tenant_id: u64, name: &str) -> String {
    format!("{tenant_id}:{name}")
}

#[cfg(test)]
#[path = "alert_tests.rs"]
mod tests;
