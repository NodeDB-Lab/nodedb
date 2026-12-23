// SPDX-License-Identifier: BUSL-1.1

//! The SRIDs a procedural body names.
//!
//! A trigger, procedure, schedule or procedural function body is a
//! `BEGIN ... END` block. The scan parses it with the parser that runs it
//! and reads every statement and expression in it.

use nodedb_query::geo_functions::type_names_srid;

use super::text::{holds_code, text_computes_srid, text_srid_use};
use super::usage::SridUse;
use crate::control::planner::procedural::ast::{ProceduralBlock, Statement};
use crate::control::planner::procedural::parse_block;

/// What the `BEGIN ... END` block `body` says about `code`.
///
/// `CREATE` refuses a body that does not parse, so a stored one is not what
/// a `CREATE` wrote. Its content is unknown, and it counts as `Unreadable`
/// for every code.
///
/// A variable can carry the code from an assignment to the SRID argument of
/// another statement. A body that computes an SRID argument and holds the
/// code anywhere counts as `Unreadable` too.
pub fn body_srid_use(body: &str, code: u32) -> SridUse {
    let Ok(block) = parse_block(body) else {
        return SridUse::Unreadable;
    };
    let mut found = SridUse::Absent;
    let mut computed = false;
    visit_block(&block, &mut |part| match part {
        BlockPart::Type(text) => {
            found = found.max(SridUse::from_names(type_names_srid(text, code)));
        }
        BlockPart::Text(text) => {
            found = found.max(text_srid_use(text, code));
            computed |= text_computes_srid(text);
        }
    });
    if computed && holds_code(body, code) {
        found = found.max(SridUse::Unreadable);
    }
    found
}

/// One part of a block that can hold an SRID role.
enum BlockPart<'a> {
    /// A declared type.
    Type(&'a str),
    /// Expression or statement text.
    Text(&'a str),
}

fn visit_block(block: &ProceduralBlock, visit: &mut dyn FnMut(BlockPart<'_>)) {
    visit_statements(&block.statements, visit);
    for handler in &block.exception_handlers {
        visit_statements(&handler.body, visit);
    }
}

/// Visits every part of `statements`, with every block nested in them.
/// Exhaustive, so a new statement kind decides here what it holds.
fn visit_statements(statements: &[Statement], visit: &mut dyn FnMut(BlockPart<'_>)) {
    for statement in statements {
        match statement {
            Statement::Declare {
                name: _,
                data_type,
                default,
            } => {
                visit(BlockPart::Type(data_type));
                if let Some(default) = default {
                    visit(BlockPart::Text(&default.sql));
                }
            }
            Statement::Assign { target: _, expr } | Statement::Return { expr } => {
                visit(BlockPart::Text(&expr.sql));
            }
            Statement::If {
                condition,
                then_block,
                elsif_branches,
                else_block,
            } => {
                visit(BlockPart::Text(&condition.sql));
                visit_statements(then_block, visit);
                for branch in elsif_branches {
                    visit(BlockPart::Text(&branch.condition.sql));
                    visit_statements(&branch.body, visit);
                }
                if let Some(body) = else_block {
                    visit_statements(body, visit);
                }
            }
            Statement::Loop { body } => visit_statements(body, visit),
            Statement::While { condition, body } => {
                visit(BlockPart::Text(&condition.sql));
                visit_statements(body, visit);
            }
            Statement::For {
                var: _,
                start,
                end,
                reverse: _,
                body,
            } => {
                visit(BlockPart::Text(&start.sql));
                visit(BlockPart::Text(&end.sql));
                visit_statements(body, visit);
            }
            Statement::ReturnQuery { query } => visit(BlockPart::Text(query)),
            Statement::Raise { level: _, message } => visit(BlockPart::Text(&message.sql)),
            Statement::Sql { sql } => visit(BlockPart::Text(sql)),
            Statement::Break
            | Statement::Continue
            | Statement::Commit
            | Statement::Rollback
            | Statement::Savepoint { name: _ }
            | Statement::RollbackTo { name: _ }
            | Statement::ReleaseSavepoint { name: _ } => {}
        }
    }
}

#[cfg(test)]
#[path = "block_tests.rs"]
mod tests;
