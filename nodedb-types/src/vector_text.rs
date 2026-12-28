// SPDX-License-Identifier: Apache-2.0

//! Vector-text parsing shared by the SQL planner and the Data Plane.

/// Parse a vector from string representations produced by SQL literals or
/// text parameters.
///
/// Handles:
/// - `"[0.1, 0.2, 0.3]"` (JSON-style)
/// - `"{0.1, 0.2, 0.3}"` (PostgreSQL array text, as a `float4[]` cell is returned)
/// - `"ARRAY[0.1, 0.2, 0.3]"` (SQL literal)
/// - `"ArrayLiteral([Literal(Float(0.9)), Literal(Float(0.1)), ...])"` (sqlparser debug repr)
///
/// Bare numbers (`"7"`), empty brace/arity forms (`"{}"`) and non-finite
/// values (`"nan"`, `"inf"`) are refused.
pub fn parse_vector_string(s: &str) -> Option<Vec<f32>> {
    if crate::starts_with_ascii_case_insensitive(s, "ARRAY[") {
        let start = "ARRAY[".len();
        let end = s.rfind(']')?;
        if end <= start {
            return None;
        }
        return parse_float_list(&s[start..end]);
    }

    if s.starts_with('[') && s.ends_with(']') {
        return parse_float_list(&s[1..s.len() - 1]);
    }

    if s.starts_with('{') && s.ends_with('}') {
        let inner = &s[1..s.len() - 1];
        if inner.trim().is_empty() {
            return None;
        }
        return parse_float_list(inner);
    }

    if s.starts_with("ArrayLiteral(") {
        let floats: Vec<f32> = s
            .split("Float(")
            .skip(1)
            .filter_map(|chunk| {
                let end = chunk.find(')')?;
                chunk[..end].parse::<f32>().ok()
            })
            .collect();
        if !floats.is_empty() && floats.iter().all(|f| f.is_finite()) {
            return Some(floats);
        }
    }

    None
}

fn parse_float_list(inner: &str) -> Option<Vec<f32>> {
    let mut floats = Vec::new();
    for tok in inner.split(',') {
        let tok = tok.trim();
        if tok.is_empty() {
            continue;
        }
        let f: f32 = tok.parse().ok()?;
        if !f.is_finite() {
            return None;
        }
        floats.push(f);
    }
    Some(floats)
}

#[cfg(test)]
mod tests {
    use super::parse_vector_string;

    #[test]
    fn parses_bracket_and_array_forms() {
        assert_eq!(parse_vector_string("[1.0, 2.5]"), Some(vec![1.0, 2.5]));
        assert_eq!(
            parse_vector_string("ARRAY[1, 2, 3]"),
            Some(vec![1.0, 2.0, 3.0])
        );
        assert_eq!(
            parse_vector_string("array[0.5, -0.5]"),
            Some(vec![0.5, -0.5])
        );
    }

    #[test]
    fn parses_postgresql_array_text() {
        assert_eq!(parse_vector_string("{1,0.5,0}"), Some(vec![1.0, 0.5, 0.0]));
        assert_eq!(
            parse_vector_string("{ 0.25 , -0.5 }"),
            Some(vec![0.25, -0.5])
        );
    }

    #[test]
    fn rejects_bare_numbers_and_non_finite() {
        assert_eq!(parse_vector_string("7"), None);
        assert_eq!(parse_vector_string("[1.0, nan]"), None);
        assert_eq!(parse_vector_string("[1.0, inf]"), None);
        assert_eq!(parse_vector_string("bad"), None);
        assert_eq!(parse_vector_string("{}"), None);
        assert_eq!(parse_vector_string("{ }"), None);
        assert_eq!(parse_vector_string("{1.0, nan}"), None);
        assert_eq!(parse_vector_string("{1.0, 0.5} extra"), None);
    }
}
