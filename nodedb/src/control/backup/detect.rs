// SPDX-License-Identifier: BUSL-1.1

//! Pre-sqlparser detection of the wire-streaming COPY shapes used by
//! BACKUP and RESTORE. These shapes don't fit the plain `COPY <table>`
//! grammar sqlparser supports, so we recognise them with a tight
//! tokenizer pass before the SQL ever reaches sqlparser.

/// Tenant selector accepted by wire backup and restore `COPY` forms.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CopyTenantTarget {
    Id(u64),
    Name(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CopyIntent {
    /// `COPY (BACKUP TENANT <id|name>) TO STDOUT`
    BackupTenant { tenant: CopyTenantTarget },
    /// `COPY tenant_restore(<id|name>) FROM STDIN [FORCE] [DRY RUN]`
    RestoreTenant {
        tenant: CopyTenantTarget,
        dry_run: bool,
        force: bool,
    },
}

/// Returns Some(intent) if the SQL is one of the recognised wire-COPY shapes.
/// Tokenisation is whitespace-only and case-insensitive on keywords.
pub fn detect(sql: &str) -> Option<CopyIntent> {
    let trimmed = sql.trim().trim_end_matches(';').trim();
    let upper = trimmed.to_ascii_uppercase();

    // Quick reject: every recognised shape starts with COPY.
    if !upper.starts_with("COPY ") && !upper.starts_with("COPY\t") {
        return None;
    }

    if let Some(intent) = match_backup(trimmed, &upper) {
        return Some(intent);
    }
    if let Some(intent) = match_restore(trimmed, &upper) {
        return Some(intent);
    }
    None
}

fn skip_ws(s: &str, mut pos: usize) -> usize {
    while let Some(b) = s.as_bytes().get(pos) {
        if b.is_ascii_whitespace() {
            pos += 1;
        } else {
            break;
        }
    }
    pos
}

fn strip_kw_ws(upper: &str, pos: usize, kw: &str) -> Option<usize> {
    if !upper.get(pos..)?.starts_with(kw) {
        return None;
    }
    let after_kw = pos + kw.len();
    let next = skip_ws(upper, after_kw);
    if next == after_kw {
        return None;
    }
    Some(next)
}

fn parse_paren_target(sql: &str, upper: &str, start: usize) -> Option<(CopyTenantTarget, usize)> {
    let pos = skip_ws(upper, start);
    let rest = sql.get(pos..)?;
    if let Some(quote) = rest.chars().next().filter(|c| *c == '\'' || *c == '"') {
        let content_start = pos + quote.len_utf8();
        let rel_end = sql.get(content_start..)?.find(quote)?;
        let inner = &sql[content_start..content_start + rel_end];
        if inner.is_empty() {
            return None;
        }
        let after_quote = skip_ws(upper, content_start + rel_end + quote.len_utf8());
        if !upper.get(after_quote..)?.starts_with(')') {
            return None;
        }
        return Some((CopyTenantTarget::Name(inner.to_string()), after_quote + 1));
    }

    let rel_close = upper.get(pos..)?.find(')')?;
    let close_pos = pos + rel_close;
    let token = sql[pos..close_pos].trim();
    if token.is_empty()
        || token.starts_with('-')
        || token
            .chars()
            .any(|c| c.is_whitespace() || matches!(c, '\'' | '"' | '(' | ')' | ',' | ';'))
    {
        return None;
    }
    let target = match token.parse::<u64>() {
        Ok(id) => CopyTenantTarget::Id(id),
        Err(_) => CopyTenantTarget::Name(token.to_string()),
    };
    Some((target, close_pos + 1))
}

fn match_backup(sql: &str, upper: &str) -> Option<CopyIntent> {
    // Pattern: COPY ( BACKUP TENANT <id|name> ) TO STDOUT
    let mut pos = strip_kw_ws(upper, 0, "COPY")?;
    if !upper.get(pos..)?.starts_with('(') {
        return None;
    }
    pos = skip_ws(upper, pos + 1);
    pos = strip_kw_ws(upper, pos, "BACKUP")?;
    pos = strip_kw_ws(upper, pos, "TENANT")?;

    let (tenant, after_close) = parse_paren_target(sql, upper, pos)?;
    let pos = skip_ws(upper, after_close);
    let pos = strip_kw_ws(upper, pos, "TO")?;
    let after_to = upper.get(pos..)?;
    let tail = after_to.strip_prefix("STDOUT")?.trim();
    if !tail.is_empty() {
        return None;
    }
    Some(CopyIntent::BackupTenant { tenant })
}

fn match_restore(sql: &str, upper: &str) -> Option<CopyIntent> {
    // Pattern: COPY tenant_restore ( <id|name> ) FROM STDIN [FORCE] [DRY RUN]
    let mut pos = strip_kw_ws(upper, 0, "COPY")?;
    if !upper.get(pos..)?.starts_with("TENANT_RESTORE") {
        return None;
    }
    pos = skip_ws(upper, pos + "TENANT_RESTORE".len());
    if !upper.get(pos..)?.starts_with('(') {
        return None;
    }

    let (tenant, after_close) = parse_paren_target(sql, upper, pos + 1)?;
    let pos = skip_ws(upper, after_close);
    let pos = strip_kw_ws(upper, pos, "FROM")?;
    let after_from = upper.get(pos..)?;
    let after_stdin = after_from.strip_prefix("STDIN")?;
    if !after_stdin.is_empty() && !after_stdin.starts_with(char::is_whitespace) {
        return None;
    }

    // Optional trailing modifiers in any order: FORCE and DRY RUN (or DRYRUN).
    // Collapse "DRY RUN" to a single token so a flat word scan can validate
    // that nothing unrecognised trails STDIN.
    let normalized = after_stdin.trim().replace("DRY RUN", "DRYRUN");
    let mut dry_run = false;
    let mut force = false;
    for token in normalized.split_whitespace() {
        match token {
            "DRYRUN" => dry_run = true,
            "FORCE" => force = true,
            _ => return None,
        }
    }

    Some(CopyIntent::RestoreTenant {
        tenant,
        dry_run,
        force,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn detects_backup() {
        assert_eq!(
            detect("COPY (BACKUP TENANT 7) TO STDOUT"),
            Some(CopyIntent::BackupTenant {
                tenant: CopyTenantTarget::Id(7)
            })
        );
    }

    #[test]
    fn detects_backup_with_trailing_semicolon_and_whitespace() {
        assert_eq!(
            detect("  copy ( backup tenant 42 ) to stdout ;  "),
            Some(CopyIntent::BackupTenant {
                tenant: CopyTenantTarget::Id(42)
            })
        );
    }

    #[test]
    fn detects_backup_and_restore_by_name() {
        assert_eq!(
            detect("COPY (BACKUP TENANT Acme) TO STDOUT"),
            Some(CopyIntent::BackupTenant {
                tenant: CopyTenantTarget::Name("Acme".into())
            })
        );
        assert_eq!(
            detect("COPY (BACKUP TENANT 'alpha') TO STDOUT"),
            Some(CopyIntent::BackupTenant {
                tenant: CopyTenantTarget::Name("alpha".into())
            })
        );
        assert_eq!(
            detect("COPY tenant_restore(Acme) FROM STDIN FORCE DRY RUN"),
            Some(CopyIntent::RestoreTenant {
                tenant: CopyTenantTarget::Name("Acme".into()),
                dry_run: true,
                force: true,
            })
        );
        assert_eq!(
            detect("COPY tenant_restore('alpha') FROM STDIN"),
            Some(CopyIntent::RestoreTenant {
                tenant: CopyTenantTarget::Name("alpha".into()),
                dry_run: false,
                force: false,
            })
        );
    }

    #[test]
    fn detects_restore() {
        assert_eq!(
            detect("COPY tenant_restore(7) FROM STDIN"),
            Some(CopyIntent::RestoreTenant {
                tenant: CopyTenantTarget::Id(7),
                dry_run: false,
                force: false
            })
        );
    }

    #[test]
    fn detects_restore_dry_run() {
        assert_eq!(
            detect("COPY tenant_restore(7) FROM STDIN DRY RUN"),
            Some(CopyIntent::RestoreTenant {
                tenant: CopyTenantTarget::Id(7),
                dry_run: true,
                force: false
            })
        );
        assert_eq!(
            detect("COPY tenant_restore(7) FROM STDIN DRYRUN"),
            Some(CopyIntent::RestoreTenant {
                tenant: CopyTenantTarget::Id(7),
                dry_run: true,
                force: false
            })
        );
    }

    #[test]
    fn detects_restore_force() {
        assert_eq!(
            detect("COPY tenant_restore(7) FROM STDIN FORCE"),
            Some(CopyIntent::RestoreTenant {
                tenant: CopyTenantTarget::Id(7),
                dry_run: false,
                force: true
            })
        );
    }

    #[test]
    fn detects_restore_force_and_dry_run_any_order() {
        assert_eq!(
            detect("COPY tenant_restore(7) FROM STDIN FORCE DRY RUN"),
            Some(CopyIntent::RestoreTenant {
                tenant: CopyTenantTarget::Id(7),
                dry_run: true,
                force: true
            })
        );
        assert_eq!(
            detect("COPY tenant_restore(7) FROM STDIN DRY RUN FORCE"),
            Some(CopyIntent::RestoreTenant {
                tenant: CopyTenantTarget::Id(7),
                dry_run: true,
                force: true
            })
        );
    }

    #[test]
    fn rejects_unknown_restore_modifier() {
        assert_eq!(detect("COPY tenant_restore(7) FROM STDIN BOGUS"), None);
    }

    #[test]
    fn rejects_legacy_path_form() {
        assert_eq!(detect("BACKUP TENANT 7 TO '/tmp/x.bak'"), None);
        assert_eq!(detect("RESTORE TENANT 7 FROM '/tmp/x.bak'"), None);
    }

    #[test]
    fn rejects_garbage() {
        assert_eq!(detect("SELECT 1"), None);
        assert_eq!(detect("COPY tenant_restore"), None);
        assert_eq!(detect("COPY (BACKUP TENANT ) TO STDOUT"), None);
        assert_eq!(detect("COPY (BACKUP TENANT '') TO STDOUT"), None);
        assert_eq!(detect("COPY (BACKUP TENANT a b) TO STDOUT"), None);
        assert_eq!(detect("COPY (BACKUP TENANT -1) TO STDOUT"), None);
        assert_eq!(detect("COPY (BACKUP TENANT 7) TO STDIN"), None);
    }
}
