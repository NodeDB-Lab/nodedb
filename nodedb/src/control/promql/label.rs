// SPDX-License-Identifier: BUSL-1.1

//! PromQL label matchers: `=`, `!=`, `=~`, `!~`.

/// Label match operation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LabelMatchOp {
    /// Exact equality (`=`).
    Equal,
    /// Exact inequality (`!=`).
    NotEqual,
    /// Regex match (`=~`).
    RegexMatch,
    /// Negated regex match (`!~`).
    RegexNotMatch,
}

/// A single label matcher: `label_name op "value"`.
#[derive(Debug, Clone)]
pub struct LabelMatcher {
    pub name: String,
    pub op: LabelMatchOp,
    pub value: String,
    /// Compiled regex (only for `=~` and `!~`).
    regex: Option<regex::Regex>,
}

impl LabelMatcher {
    /// Build a matcher. A regex that does not compile is an error, so `=~`
    /// never matches nothing and `!~` never matches everything by accident.
    pub fn new(
        name: String,
        op: LabelMatchOp,
        value: String,
    ) -> Result<Self, super::error::PromqlError> {
        let regex = match &op {
            LabelMatchOp::RegexMatch | LabelMatchOp::RegexNotMatch => {
                // Prometheus anchors regexes implicitly: ^value$
                let pattern = format!("^(?:{value})$");
                Some(regex::Regex::new(&pattern).map_err(|e| {
                    super::error::PromqlError::InvalidRegex {
                        name: name.clone(),
                        detail: e.to_string(),
                    }
                })?)
            }
            LabelMatchOp::Equal | LabelMatchOp::NotEqual => None,
        };
        Ok(Self {
            name,
            op,
            value,
            regex,
        })
    }

    /// Test whether a label value matches this matcher.
    pub fn matches(&self, actual: &str) -> bool {
        match &self.op {
            LabelMatchOp::Equal => actual == self.value,
            LabelMatchOp::NotEqual => actual != self.value,
            LabelMatchOp::RegexMatch => self.regex.as_ref().is_some_and(|r| r.is_match(actual)),
            LabelMatchOp::RegexNotMatch => self.regex.as_ref().is_none_or(|r| !r.is_match(actual)),
        }
    }

    /// Test whether a full label set matches this matcher.
    ///
    /// If the label is absent, treats it as empty string (Prometheus semantics).
    pub fn matches_labels(&self, labels: &super::types::Labels) -> bool {
        let actual = labels.get(&self.name).map_or("", |s| s.as_str());
        self.matches(actual)
    }
}

/// Check if a label set matches ALL matchers.
pub fn matches_all(matchers: &[LabelMatcher], labels: &super::types::Labels) -> bool {
    matchers.iter().all(|m| m.matches_labels(labels))
}

#[cfg(test)]
#[path = "label_tests.rs"]
mod tests;
