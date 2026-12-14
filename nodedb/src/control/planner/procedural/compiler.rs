// SPDX-License-Identifier: BUSL-1.1

//! Procedural SQL → expression compiler.
//!
//! Compiles a `ProceduralBlock` AST into an equivalent SQL expression string.
//! The output is a single SQL expression (not a statement) that can be registered
//! as a DataFusion ScalarUDF body.
//!
//! **Compilation rules:**
//! - `IF/ELSIF/ELSE` → `CASE WHEN ... THEN ... END`
//! - `DECLARE x := expr` → inlined at each use site
//! - `FOR i IN 1..N LOOP` → unrolled CASE WHEN chain
//! - `RETURN expr` → the expression value at that branch
//! - Subqueries in conditions → passed through (DataFusion plans as semi-joins)

use std::collections::HashMap;

use super::ast::*;
use super::error::ProceduralError;
use super::validate::{MAX_LOOP_UNROLL, loop_iteration_count};

/// Compile a procedural block into a single SQL expression string.
///
/// The resulting expression can be used as the body of a DataFusion ScalarUDF.
/// Variables declared with DECLARE are inlined at each use site.
///
/// Returns the compiled SQL expression, or an error if the block cannot be
/// compiled to a single expression.
pub fn compile_to_sql(block: &ProceduralBlock) -> Result<String, ProceduralError> {
    let mut ctx = CompileContext::new();
    compile_statements(&block.statements, &mut ctx)
}

/// Tracks variable bindings for inlining DECLARE/ASSIGN.
struct CompileContext {
    /// Variable name → SQL expression for inlining.
    variables: HashMap<String, String>,
}

impl CompileContext {
    fn new() -> Self {
        Self {
            variables: HashMap::new(),
        }
    }

    /// Substitute known variables in a SQL expression.
    fn substitute(&self, sql: &str) -> String {
        substitute_identifiers(sql, &self.variables)
    }
}

/// Statements and loop bindings the compiler walks in order.
enum Step<'a> {
    Run(&'a Statement),
    /// Set a loop variable, or restore what it shadowed.
    Bind(String, Option<String>),
}

/// A compiled value. A `CASE` stays open so a later branch chain joins its
/// `WHEN` list instead of nesting.
enum Compiled {
    Plain(String),
    Case {
        whens: Vec<String>,
        otherwise: String,
    },
}

impl Compiled {
    fn into_sql(self) -> String {
        match self {
            Compiled::Plain(sql) => sql,
            Compiled::Case { whens, otherwise } => {
                format!("CASE {} ELSE {otherwise} END", whens.join(" "))
            }
        }
    }
}

/// Upper bound on the statements one body expands to. Each branch carries the
/// statements after it, so sequential branches multiply.
const MAX_COMPILED_STEPS: usize = 10_000;

/// Compile a list of statements into a single SQL expression.
///
/// The first RETURN reached in control flow sets the value. A branch or loop
/// that returns nothing falls through to the statements after it. If no RETURN
/// is reached, the expression evaluates to NULL.
fn compile_statements(
    stmts: &[Statement],
    ctx: &mut CompileContext,
) -> Result<String, ProceduralError> {
    let steps: Vec<Step<'_>> = stmts.iter().map(Step::Run).collect();
    let mut budget = MAX_COMPILED_STEPS;
    Ok(compile_steps(&steps, ctx, &mut budget)?.into_sql())
}

fn compile_steps(
    steps: &[Step<'_>],
    ctx: &mut CompileContext,
    budget: &mut usize,
) -> Result<Compiled, ProceduralError> {
    for (index, step) in steps.iter().enumerate() {
        *budget = budget.checked_sub(1).ok_or_else(|| {
            ProceduralError::compile(format!(
                "function body expands to more than {MAX_COMPILED_STEPS} statements. \
                 Use CREATE PROCEDURE"
            ))
        })?;
        let stmt = match step {
            Step::Run(stmt) => *stmt,
            Step::Bind(name, value) => {
                match value {
                    Some(value) => ctx.variables.insert(name.clone(), value.clone()),
                    None => ctx.variables.remove(name),
                };
                continue;
            }
        };
        let rest = &steps[index + 1..];
        match stmt {
            Statement::Declare { name, default, .. } => {
                let expr = match default {
                    Some(e) => ctx.substitute(&e.sql),
                    None => "NULL".into(),
                };
                ctx.variables.insert(name.to_lowercase(), expr);
            }
            Statement::Assign { target, expr } => {
                let substituted = ctx.substitute(&expr.sql);
                ctx.variables.insert(target.to_lowercase(), substituted);
            }
            Statement::If {
                condition,
                then_block,
                elsif_branches,
                else_block,
            } => {
                let branches = std::iter::once((condition, then_block)).chain(
                    elsif_branches
                        .iter()
                        .map(|branch| (&branch.condition, &branch.body)),
                );
                let mut whens = Vec::new();
                for (condition, body) in branches {
                    let condition = ctx.substitute(&condition.sql);
                    let value = compile_branch(body, rest, ctx, budget)?.into_sql();
                    whens.push(format!("WHEN {condition} THEN {value}"));
                }
                let otherwise = else_block.as_deref().unwrap_or_default();
                let otherwise = match compile_branch(otherwise, rest, ctx, budget)? {
                    Compiled::Plain(sql) => sql,
                    Compiled::Case {
                        whens: more,
                        otherwise,
                    } => {
                        whens.extend(more);
                        otherwise
                    }
                };
                return Ok(Compiled::Case { whens, otherwise });
            }
            Statement::Return { expr } => {
                return Ok(Compiled::Plain(ctx.substitute(&expr.sql)));
            }
            Statement::For {
                var,
                start,
                end,
                reverse,
                body,
            } => {
                let mut unrolled = unroll_for(var, start, end, *reverse, body, ctx)?;
                unrolled.extend(rest.iter().map(Step::again));
                return compile_steps(&unrolled, ctx, budget);
            }
            Statement::Raise {
                level: RaiseLevel::Exception,
                ..
            } => {
                // RAISE EXCEPTION in a branch terminates that path.
                // We can't represent this directly in a CASE WHEN expression.
                // For now, raise in a non-branching position → compile error.
                return Err(ProceduralError::compile(
                    "RAISE EXCEPTION outside an IF branch cannot be compiled to an expression. \
                     Move it inside an IF block or use CREATE PROCEDURE",
                ));
            }
            Statement::ReturnQuery { query } => {
                // RETURN QUERY compiles to a subquery expression.
                // This enables table-valued functions: the function body becomes
                // `(SELECT ... FROM ... WHERE ...)` which DataFusion can inline.
                return Ok(Compiled::Plain(format!("({})", ctx.substitute(query))));
            }
            // LOOP/WHILE rejected by validator for function bodies.
            Statement::Loop { .. } | Statement::While { .. } => {
                return Err(ProceduralError::compile(
                    "LOOP/WHILE cannot be compiled to an expression. \
                     Use FOR with literal bounds or CREATE PROCEDURE",
                ));
            }
            // Break/Continue should not appear outside loops (validator catches this).
            Statement::Break | Statement::Continue => {
                return Err(ProceduralError::compile("BREAK/CONTINUE outside of a loop"));
            }
            // Raise NOTICE/WARNING — informational, skip (no expression effect).
            Statement::Raise { .. } => {}
            // Side-effecting SQL / transaction control — should be caught by validator.
            Statement::Sql { .. }
            | Statement::Commit
            | Statement::Rollback
            | Statement::Savepoint { .. }
            | Statement::RollbackTo { .. }
            | Statement::ReleaseSavepoint { .. } => {
                return Err(ProceduralError::compile(
                    "DML/transaction control not allowed in function bodies",
                ));
            }
        }
    }

    // No RETURN on this path: the function returns NULL.
    Ok(Compiled::Plain("NULL".into()))
}

impl<'a> Step<'a> {
    fn again(&self) -> Step<'a> {
        match self {
            Step::Run(stmt) => Step::Run(stmt),
            Step::Bind(name, value) => Step::Bind(name.clone(), value.clone()),
        }
    }
}

/// Compile one branch body followed by the statements after its `IF`.
/// Assignments stay local to the branch.
fn compile_branch(
    body: &[Statement],
    rest: &[Step<'_>],
    ctx: &CompileContext,
    budget: &mut usize,
) -> Result<Compiled, ProceduralError> {
    let steps: Vec<Step<'_>> = body
        .iter()
        .map(Step::Run)
        .chain(rest.iter().map(Step::again))
        .collect();
    compile_steps(&steps, &mut ctx.clone_vars(), budget)
}

/// Unroll a `FOR` over literal bounds into its body once per value, with the
/// loop variable bound, then restore what the variable shadowed.
fn unroll_for<'a>(
    var: &str,
    start: &SqlExpr,
    end: &SqlExpr,
    reverse: bool,
    body: &'a [Statement],
    ctx: &CompileContext,
) -> Result<Vec<Step<'a>>, ProceduralError> {
    let start_val = start.sql.trim().parse::<i64>().map_err(|_| {
        ProceduralError::compile("FOR loop start must be integer literal in function bodies")
    })?;
    let end_val = end.sql.trim().parse::<i64>().map_err(|_| {
        ProceduralError::compile("FOR loop end must be integer literal in function bodies")
    })?;

    let count = loop_iteration_count(start_val, end_val, reverse);
    if count > MAX_LOOP_UNROLL as u128 {
        return Err(ProceduralError::compile(format!(
            "FOR loop has {count} iterations, exceeds unrolling threshold ({MAX_LOOP_UNROLL})"
        )));
    }

    let name = var.to_lowercase();
    let shadowed = ctx.variables.get(&name).cloned();
    let mut steps = Vec::new();
    for step in 0..count {
        let value = if reverse {
            start_val - step as i64
        } else {
            start_val + step as i64
        };
        steps.push(Step::Bind(name.clone(), Some(value.to_string())));
        steps.extend(body.iter().map(Step::Run));
    }
    steps.push(Step::Bind(name, shadowed));
    Ok(steps)
}

impl CompileContext {
    /// Create a snapshot of the current variable bindings.
    /// Used for branches (IF/ELSE) that shouldn't leak assignments to siblings.
    fn clone_vars(&self) -> Self {
        Self {
            variables: self.variables.clone(),
        }
    }
}

/// Substitute all known variables in one lexical pass. Replacement text is
/// copied, never revisited, so binding expansion is deterministic.
fn substitute_identifiers(sql: &str, variables: &HashMap<String, String>) -> String {
    let mut output = String::with_capacity(sql.len());
    let mut cursor = 0;
    while cursor < sql.len() {
        let end = opaque_end(sql, cursor);
        if end > cursor {
            output.push_str(&sql[cursor..end]);
            cursor = end;
        } else if let Some(ch) = sql[cursor..].chars().next() {
            if is_identifier_start(ch) {
                let end = consume_identifier(sql, cursor);
                let token = &sql[cursor..end];
                if let Some(value) = variables.get(&token.to_lowercase()) {
                    output.push('(');
                    output.push_str(value);
                    output.push(')');
                } else {
                    output.push_str(token);
                }
                cursor = end;
            } else {
                output.push(ch);
                cursor += ch.len_utf8();
            }
        }
    }
    output
}

fn opaque_end(sql: &str, start: usize) -> usize {
    let bytes = sql.as_bytes();
    match bytes[start] {
        b'\'' | b'"' => consume_quoted(sql, start, bytes[start]),
        b'-' if bytes.get(start + 1) == Some(&b'-') => sql[start..]
            .find('\n')
            .map_or(sql.len(), |offset| start + offset),
        b'/' if bytes.get(start + 1) == Some(&b'*') => consume_block_comment(sql, start),
        b'$' => consume_dollar_quote(sql, start).unwrap_or(start),
        _ => start,
    }
}

fn consume_quoted(sql: &str, start: usize, quote: u8) -> usize {
    let bytes = sql.as_bytes();
    let mut cursor = start + 1;
    while cursor < bytes.len() {
        if bytes[cursor] == quote {
            cursor += 1;
            if bytes.get(cursor) != Some(&quote) {
                return cursor;
            }
            cursor += 1;
        } else {
            cursor += sql[cursor..].chars().next().map_or(1, char::len_utf8);
        }
    }
    sql.len()
}

fn consume_block_comment(sql: &str, start: usize) -> usize {
    let bytes = sql.as_bytes();
    let mut cursor = start + 2;
    let mut depth = 1usize;
    while cursor + 1 < bytes.len() {
        match (bytes[cursor], bytes[cursor + 1]) {
            (b'/', b'*') => {
                depth += 1;
                cursor += 2;
            }
            (b'*', b'/') => {
                depth -= 1;
                cursor += 2;
                if depth == 0 {
                    return cursor;
                }
            }
            _ => cursor += sql[cursor..].chars().next().map_or(1, char::len_utf8),
        }
    }
    sql.len()
}

fn consume_dollar_quote(sql: &str, start: usize) -> Option<usize> {
    let rest = &sql[start..];
    let close = rest[1..].find('$')? + 1;
    let tag = &rest[..=close];
    let tag_body = &tag[1..tag.len() - 1];
    if !tag_body.is_empty()
        && (!tag_body
            .chars()
            .next()
            .is_some_and(|ch| ch == '_' || ch.is_alphabetic())
            || !tag_body.chars().all(|ch| ch == '_' || ch.is_alphanumeric()))
    {
        return None;
    }
    let body_start = start + tag.len();
    Some(
        sql[body_start..]
            .find(tag)
            .map_or(sql.len(), |offset| body_start + offset + tag.len()),
    )
}

fn is_identifier_start(ch: char) -> bool {
    ch == '_' || ch.is_alphabetic()
}
fn is_identifier_continue(ch: char) -> bool {
    ch == '_' || ch == '$' || ch.is_alphanumeric()
}
fn consume_identifier(sql: &str, start: usize) -> usize {
    sql[start..]
        .char_indices()
        .find_map(|(offset, ch)| {
            (offset > 0 && !is_identifier_continue(ch)).then_some(start + offset)
        })
        .unwrap_or(sql.len())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_block(stmts: Vec<Statement>) -> ProceduralBlock {
        ProceduralBlock {
            statements: stmts,
            exception_handlers: Vec::new(),
        }
    }

    #[test]
    fn compile_simple_return() {
        let block = make_block(vec![Statement::Return {
            expr: SqlExpr::new("42"),
        }]);
        assert_eq!(compile_to_sql(&block).unwrap(), "42");
    }

    #[test]
    fn compile_if_else() {
        let block = make_block(vec![Statement::If {
            condition: SqlExpr::new("x > 0"),
            then_block: vec![Statement::Return {
                expr: SqlExpr::new("'positive'"),
            }],
            elsif_branches: vec![],
            else_block: Some(vec![Statement::Return {
                expr: SqlExpr::new("'non-positive'"),
            }]),
        }]);
        let sql = compile_to_sql(&block).unwrap();
        assert!(sql.contains("CASE"));
        assert!(sql.contains("WHEN x > 0 THEN 'positive'"));
        assert!(sql.contains("ELSE 'non-positive'"));
    }

    #[test]
    fn compile_if_elsif_else() {
        let block = make_block(vec![Statement::If {
            condition: SqlExpr::new("score > 0.9"),
            then_block: vec![Statement::Return {
                expr: SqlExpr::new("'critical'"),
            }],
            elsif_branches: vec![
                ElsIfBranch {
                    condition: SqlExpr::new("score > 0.7"),
                    body: vec![Statement::Return {
                        expr: SqlExpr::new("'high'"),
                    }],
                },
                ElsIfBranch {
                    condition: SqlExpr::new("score > 0.4"),
                    body: vec![Statement::Return {
                        expr: SqlExpr::new("'medium'"),
                    }],
                },
            ],
            else_block: Some(vec![Statement::Return {
                expr: SqlExpr::new("'low'"),
            }]),
        }]);
        let sql = compile_to_sql(&block).unwrap();
        assert_eq!(
            sql,
            "CASE WHEN score > 0.9 THEN 'critical' \
             WHEN score > 0.7 THEN 'high' \
             WHEN score > 0.4 THEN 'medium' \
             ELSE 'low' END"
        );
    }

    #[test]
    fn compile_declare_and_inline() {
        let block = make_block(vec![
            Statement::Declare {
                name: "threshold".into(),
                data_type: "FLOAT".into(),
                default: Some(SqlExpr::new("0.5")),
            },
            Statement::If {
                condition: SqlExpr::new("score > threshold"),
                then_block: vec![Statement::Return {
                    expr: SqlExpr::new("'high'"),
                }],
                elsif_branches: vec![],
                else_block: Some(vec![Statement::Return {
                    expr: SqlExpr::new("'low'"),
                }]),
            },
        ]);
        let sql = compile_to_sql(&block).unwrap();
        // threshold should be inlined as (0.5)
        assert!(sql.contains("score > (0.5)"));
    }

    #[test]
    fn compile_variable_reassign() {
        let block = make_block(vec![
            Statement::Declare {
                name: "x".into(),
                data_type: "INT".into(),
                default: Some(SqlExpr::new("1")),
            },
            Statement::Assign {
                target: "x".into(),
                expr: SqlExpr::new("x + 1"),
            },
            Statement::Return {
                expr: SqlExpr::new("x"),
            },
        ]);
        let sql = compile_to_sql(&block).unwrap();
        // x starts as 1, then x := x+1 = (1)+1, then RETURN x = ((1) + 1)
        assert!(sql.contains("(1) + 1"));
    }

    #[test]
    fn compile_for_loop_unrolled() {
        let block = make_block(vec![Statement::For {
            var: "i".into(),
            start: SqlExpr::new("1"),
            end: SqlExpr::new("3"),
            reverse: false,
            body: vec![Statement::Return {
                expr: SqlExpr::new("i * 2"),
            }],
        }]);
        let sql = compile_to_sql(&block).unwrap();
        // First iteration: i=1, body = "(1) * 2" (variable inlined with parens).
        assert!(sql.contains("(1) * 2"), "actual: {sql}");
    }

    fn ret(sql: &str) -> Statement {
        Statement::Return {
            expr: SqlExpr::new(sql),
        }
    }

    fn if_then(condition: &str, then_block: Vec<Statement>) -> Statement {
        Statement::If {
            condition: SqlExpr::new(condition),
            then_block,
            elsif_branches: vec![],
            else_block: None,
        }
    }

    #[test]
    fn statements_after_an_if_run_when_no_branch_returns() {
        let block = make_block(vec![if_then("x > 0", vec![ret("1")]), ret("0")]);
        assert_eq!(
            compile_to_sql(&block).unwrap(),
            "CASE WHEN x > 0 THEN 1 ELSE 0 END"
        );
    }

    #[test]
    fn a_later_iteration_of_a_conditional_for_is_reached() {
        let block = make_block(vec![Statement::For {
            var: "i".into(),
            start: SqlExpr::new("1"),
            end: SqlExpr::new("3"),
            reverse: false,
            body: vec![if_then("i = 2", vec![ret("'two'")])],
        }]);
        assert_eq!(
            compile_to_sql(&block).unwrap(),
            "CASE WHEN (1) = 2 THEN 'two' WHEN (2) = 2 THEN 'two' \
             WHEN (3) = 2 THEN 'two' ELSE NULL END"
        );
    }

    #[test]
    fn replaces_only_whole_identifier_tokens() {
        let variables = HashMap::from([("x".to_string(), "5".to_string())]);
        assert_eq!(substitute_identifiers("x + 1", &variables), "(5) + 1");
        assert_eq!(substitute_identifiers("max(x)", &variables), "max((5))");
        assert_eq!(substitute_identifiers("text", &variables), "text");
    }

    #[test]
    fn replacement_is_one_pass_and_respects_unicode_dollar_boundaries() {
        let mut variables = HashMap::new();
        variables.insert("x".into(), "y".into());
        variables.insert("y".into(), "9".into());
        variables.insert("é".into(), "11".into());
        assert_eq!(
            substitute_identifiers("x y αx xβ x$ É é", &variables),
            "(y) (9) αx xβ x$ (11) (11)"
        );
    }

    #[test]
    fn replacement_preserves_unicode_and_opaque_sql_regions() {
        let variables = HashMap::from([("x".to_string(), "5".to_string())]);
        let sql = "x + '雪x' + \"x\" -- x 雪\n/* outer x /* inner x */ 雪 */ + x";
        assert_eq!(
            substitute_identifiers(sql, &variables),
            "(5) + '雪x' + \"x\" -- x 雪\n/* outer x /* inner x */ 雪 */ + (5)"
        );
    }

    #[test]
    fn no_return_gives_null() {
        let block = make_block(vec![Statement::Declare {
            name: "x".into(),
            data_type: "INT".into(),
            default: Some(SqlExpr::new("1")),
        }]);
        assert_eq!(compile_to_sql(&block).unwrap(), "NULL");
    }

    #[test]
    fn compile_for_rejects_full_i64_range_without_allocating() {
        for (start, end, reverse) in [(i64::MIN, i64::MAX, false), (i64::MAX, i64::MIN, true)] {
            let block = make_block(vec![Statement::For {
                var: "i".into(),
                start: SqlExpr::new(start.to_string()),
                end: SqlExpr::new(end.to_string()),
                reverse,
                body: vec![Statement::Return {
                    expr: SqlExpr::new("i"),
                }],
            }]);
            assert!(compile_to_sql(&block).is_err());
        }
    }
}
