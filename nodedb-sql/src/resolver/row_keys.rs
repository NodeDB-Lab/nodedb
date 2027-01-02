// SPDX-License-Identifier: Apache-2.0

//! The row keys of a named relation's columns.

use std::collections::HashMap;

use nodedb_query::expr::relation_row_key;

/// The key each column of a named relation is emitted under, in order.
///
/// The body of the relation writes these keys, and a star over the relation
/// reads them. Both take them from here. A name that one column has is its own
/// key. Two columns of one name each take a [`relation_row_key`], which shows
/// as the name.
pub(crate) fn row_keys<'n>(names: impl Iterator<Item = &'n str> + Clone) -> Vec<String> {
    let mut counts: HashMap<&str, usize> = HashMap::new();
    for name in names.clone() {
        *counts.entry(name).or_default() += 1;
    }
    names
        .enumerate()
        .map(|(position, name)| match counts.get(name) {
            Some(1) | None => name.to_string(),
            Some(_) => relation_row_key(position, name),
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::row_keys;

    #[test]
    fn a_shared_name_takes_a_key_for_each_position() {
        assert_eq!(
            row_keys(["id", "g", "id"].into_iter()),
            ["\u{0}r0:id", "g", "\u{0}r2:id"]
        );
    }

    #[test]
    fn names_of_one_column_each_are_their_keys() {
        assert_eq!(row_keys(["id", "g"].into_iter()), ["id", "g"]);
    }
}
