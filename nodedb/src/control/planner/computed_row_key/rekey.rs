// SPDX-License-Identifier: BUSL-1.1

//! Rekey the evaluated entries of one SELECT list beside a star.

use nodedb_sql::types::{Projection, SortKey, SqlExpr, WindowSpec};

use super::key::{computed_display_name, computed_row_key};

/// Each output name a plan's rows carry under another key, with that key.
pub(super) type RowKeys = Vec<(String, String)>;

/// Rekey the evaluated entries of `projection` when it holds a star, and
/// return each alias with its key.
///
/// A renamed column (`a AS x`) reads its source column and writes nothing,
/// so it keeps its alias. A window spec and a bare sort key that name a
/// rekeyed alias follow it.
pub(super) fn rekey_projection(
    projection: &mut [Projection],
    windows: &mut [WindowSpec],
    sort_keys: &mut [SortKey],
) -> RowKeys {
    let has_star = projection
        .iter()
        .any(|p| matches!(p, Projection::Star | Projection::QualifiedStar(_)));
    if !has_star {
        return RowKeys::new();
    }
    let mut renamed = RowKeys::new();
    for (position, item) in projection.iter_mut().enumerate() {
        let alias = match item {
            Projection::Computed {
                expr: SqlExpr::Column { .. },
                ..
            }
            | Projection::Column(_)
            | Projection::Star
            | Projection::QualifiedStar(_) => continue,
            Projection::Computed { alias, .. } | Projection::CpComputed { alias, .. } => alias,
        };
        let key = computed_row_key(position, alias);
        let old = std::mem::replace(alias, key.clone());
        renamed.push((old, key));
    }
    let key_of = |alias: &str| {
        renamed
            .iter()
            .find(|(old, _)| old == alias)
            .map(|(_, key)| key.clone())
    };
    for spec in windows.iter_mut() {
        if let Some(key) = key_of(&spec.alias) {
            spec.alias = key;
        }
    }
    for sort in sort_keys.iter_mut() {
        if let SqlExpr::Column { table: None, name } = &mut sort.expr
            && let Some(key) = key_of(name)
        {
            *name = key;
        }
    }
    renamed
}

/// The renamed columns of a LATERAL inner SELECT list: each output name
/// with the source column it reads.
pub(super) fn lateral_renames(projection: &[Projection]) -> RowKeys {
    projection
        .iter()
        .filter_map(|p| match p {
            Projection::Computed {
                expr: SqlExpr::Column { name, .. },
                alias,
            } if alias != name => Some((alias.clone(), name.clone())),
            Projection::Computed { .. }
            | Projection::CpComputed { .. }
            | Projection::Column(_)
            | Projection::Star
            | Projection::QualifiedStar(_) => None,
        })
        .collect()
}

/// Rekey the evaluated entries of a LATERAL inner SELECT list, and return
/// each output name with the key its value reads.
///
/// The join reads every stored inner field, so an evaluated entry and a
/// stored column can share one name. Each evaluated entry therefore writes
/// under its own internal key, star or no star. A renamed column reads its
/// source column. An entry already keyed keeps its key.
pub(super) fn rekey_lateral_inner(projection: &mut [Projection]) -> RowKeys {
    let mut keys = lateral_renames(projection);
    for (position, item) in projection.iter_mut().enumerate() {
        let Projection::Computed { expr, alias } = item else {
            continue;
        };
        if matches!(expr, SqlExpr::Column { .. }) {
            continue;
        }
        let shown = computed_display_name(alias).into_owned();
        if shown != *alias {
            keys.push((shown, alias.clone()));
            continue;
        }
        let key = computed_row_key(position, alias);
        let old = std::mem::replace(alias, key.clone());
        keys.push((old, key));
    }
    keys
}

#[cfg(test)]
mod tests {
    use super::*;
    use nodedb_sql::types::SqlValue;

    fn column(name: &str) -> SqlExpr {
        SqlExpr::Column {
            table: None,
            name: name.into(),
        }
    }

    fn plus_one(name: &str) -> SqlExpr {
        SqlExpr::BinaryOp {
            left: Box::new(column(name)),
            op: nodedb_sql::types::BinaryOp::Add,
            right: Box::new(SqlExpr::Literal(SqlValue::Int(1))),
        }
    }

    /// Beside a star an evaluated entry and a sort key on it take the
    /// internal key. A renamed column keeps its alias.
    #[test]
    fn a_star_rekeys_evaluated_entries() {
        let mut projection = vec![
            Projection::Computed {
                expr: plus_one("b"),
                alias: "a".into(),
            },
            Projection::Computed {
                expr: column("b"),
                alias: "x".into(),
            },
            Projection::Star,
        ];
        let mut sort_keys = vec![SortKey {
            expr: column("a"),
            ascending: true,
            nulls_first: false,
        }];
        let keys = rekey_projection(&mut projection, &mut [], &mut sort_keys);
        let key = computed_row_key(0, "a");
        assert_eq!(keys, vec![("a".to_string(), key.clone())]);
        assert!(matches!(&projection[0], Projection::Computed { alias, .. } if *alias == key));
        assert!(matches!(&projection[1], Projection::Computed { alias, .. } if alias == "x"));
        assert!(matches!(&sort_keys[0].expr, SqlExpr::Column { name, .. } if *name == key));
    }

    /// Without a star nothing meets a stored column, so nothing moves.
    #[test]
    fn a_named_projection_keeps_its_aliases() {
        let mut projection = vec![Projection::Computed {
            expr: plus_one("b"),
            alias: "a".into(),
        }];
        assert!(rekey_projection(&mut projection, &mut [], &mut []).is_empty());
        assert!(matches!(&projection[0], Projection::Computed { alias, .. } if alias == "a"));
    }

    /// An evaluated inner entry writes under its own key without a star.
    #[test]
    fn a_lateral_inner_entry_takes_its_own_key() {
        let mut projection = vec![
            Projection::Computed {
                expr: plus_one("amount"),
                alias: "amount".into(),
            },
            Projection::Column("cust_id".into()),
        ];
        let keys = rekey_lateral_inner(&mut projection);
        let key = computed_row_key(0, "amount");
        assert_eq!(keys, vec![("amount".to_string(), key.clone())]);
        assert!(matches!(&projection[0], Projection::Computed { alias, .. } if *alias == key));
        // A second walk keeps the key.
        assert_eq!(rekey_lateral_inner(&mut projection), keys);
    }

    #[test]
    fn a_lateral_rename_maps_its_output_to_its_source() {
        let projection = vec![
            Projection::Computed {
                expr: SqlExpr::Column {
                    table: Some("x".into()),
                    name: "id".into(),
                },
                alias: "eid".into(),
            },
            Projection::Column("x.k".into()),
        ];
        assert_eq!(
            lateral_renames(&projection),
            vec![("eid".to_string(), "id".to_string())]
        );
    }
}
