// SPDX-License-Identifier: BUSL-1.1

//! Rekey the evaluated entries of one SELECT list beside a star.

use nodedb_sql::types::{JoinType, Projection, SortKey, SqlExpr, SqlPlan, WindowSpec};

use super::key::{computed_display_name, computed_row_key};

/// Each output name a plan's rows carry under another key, with that key.
pub(super) type RowKeys = Vec<(String, String)>;

/// Rekey the evaluated entries of `projection` when it holds a star, or
/// when two of its entries share an output name, and return each alias with
/// its key.
///
/// An evaluated value written under its alias meets any field of that name.
/// A grouped SELECT can list the key `a` and the value `b + 1 AS a`. Its tail
/// then reads the group row's `a` and writes the value under `a` again.
///
/// A renamed column (`a AS x`) reads its source column and writes nothing,
/// so it keeps its alias. A window spec that names a rekeyed alias follows
/// it, and so does a bare sort key on that window's alias.
///
/// A bare sort key on any other name reads a field the rows carry. The
/// planner sorts by an evaluated entry's expression, never by its alias. So
/// beside `*, b + 1 AS a`, the key `a` reads the stored column `a`.
pub(super) fn rekey_projection(
    projection: &mut [Projection],
    windows: &mut [WindowSpec],
    sort_keys: &mut [SortKey],
) -> RowKeys {
    let has_star = projection
        .iter()
        .any(|p| matches!(p, Projection::Star | Projection::QualifiedStar(_)));
    if !has_star && !shares_an_output_name(projection) {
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
    let window_aliases: Vec<String> = windows.iter().map(|spec| spec.alias.clone()).collect();
    for spec in windows.iter_mut() {
        if let Some(key) = key_of(&spec.alias) {
            spec.alias = key;
        }
    }
    for sort in sort_keys.iter_mut() {
        if let SqlExpr::Column { table: None, name } = &mut sort.expr
            && window_aliases.contains(name)
            && let Some(key) = key_of(name)
        {
            *name = key;
        }
    }
    renamed
}

/// Whether an evaluated entry of `projection` shows the output name of
/// another entry.
fn shares_an_output_name(projection: &[Projection]) -> bool {
    let shown: Vec<(String, bool)> = projection
        .iter()
        .filter_map(|entry| match entry {
            Projection::Column(qualified) => Some((
                qualified
                    .rsplit('.')
                    .next()
                    .unwrap_or(qualified.as_str())
                    .to_string(),
                false,
            )),
            Projection::Computed {
                expr: SqlExpr::Column { .. },
                alias,
            } => Some((computed_display_name(alias).into_owned(), false)),
            Projection::Computed { alias, .. } | Projection::CpComputed { alias, .. } => {
                Some((computed_display_name(alias).into_owned(), true))
            }
            Projection::Star | Projection::QualifiedStar(_) => None,
        })
        .collect();
    shown.iter().enumerate().any(|(index, (name, evaluated))| {
        *evaluated
            && shown
                .iter()
                .enumerate()
                .any(|(other, (other_name, _))| other != index && other_name == name)
    })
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

/// Whether `side` is the inner `Scan` of an equi-correlated LATERAL hash join.
///
/// Only that shape reads every stored field of `side` while exposing
/// `side`'s `projection` under LATERAL aliases (`rekey_lateral_inner` /
/// `lateral_inner_tail`). Subquery joins (`Semi`, `Anti*`, `Scalar*`) and
/// bounded, sorted, distinct, or windowed scans emit their own `projection`.
pub(in crate::control::planner) fn is_lateral_hash_inner(
    join_type: JoinType,
    side: &SqlPlan,
) -> bool {
    matches!(join_type, JoinType::Inner | JoinType::Left)
        && matches!(
            side,
            SqlPlan::Scan {
                alias: Some(_),
                projection,
                sort_keys,
                limit: None,
                offset: 0,
                distinct: false,
                window_functions,
                ..
            } if !projection.is_empty()
                && sort_keys.is_empty()
                && window_functions.is_empty()
        )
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

    /// Beside a star an evaluated entry takes the internal key. A renamed
    /// column keeps its alias. A bare sort key on the alias's name reads the
    /// stored column, so it keeps its name.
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
        assert!(matches!(&sort_keys[0].expr, SqlExpr::Column { name, .. } if name == "a"));
    }

    /// A sort key on a window's alias follows the window's key.
    #[test]
    fn a_window_sort_key_follows_its_window() {
        let mut projection = vec![
            Projection::Computed {
                expr: SqlExpr::Function {
                    name: "row_number".into(),
                    args: Vec::new(),
                    distinct: false,
                },
                alias: "rn".into(),
            },
            Projection::Star,
        ];
        let mut windows = vec![WindowSpec {
            function: "row_number".into(),
            args: Vec::new(),
            partition_by: Vec::new(),
            order_by: Vec::new(),
            alias: "rn".into(),
            frame: nodedb_query::WindowFrame::default(),
        }];
        let mut sort_keys = vec![SortKey {
            expr: column("rn"),
            ascending: true,
            nulls_first: false,
        }];
        rekey_projection(&mut projection, &mut windows, &mut sort_keys);
        let key = computed_row_key(0, "rn");
        assert_eq!(windows[0].alias, key);
        assert!(matches!(&sort_keys[0].expr, SqlExpr::Column { name, .. } if *name == key));
    }

    /// An evaluated entry that shares its output name with another entry
    /// takes its own key without a star. The other entry keeps its name.
    #[test]
    fn a_shared_output_name_rekeys_the_evaluated_entry() {
        let mut projection = vec![
            Projection::Column("a".into()),
            Projection::Computed {
                expr: plus_one("b"),
                alias: "a".into(),
            },
        ];
        let keys = rekey_projection(&mut projection, &mut [], &mut []);
        let key = computed_row_key(1, "a");
        assert_eq!(keys, vec![("a".to_string(), key.clone())]);
        assert!(matches!(&projection[0], Projection::Column(name) if name == "a"));
        assert!(matches!(&projection[1], Projection::Computed { alias, .. } if *alias == key));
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
