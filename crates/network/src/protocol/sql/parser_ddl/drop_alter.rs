// DROP TABLE / ALTER TABLE 解析.
use super::super::ast::*;
use super::super::parser::{P, Tok};
use super::col_type::parse_col_type;
use super::helpers::parse_col_default;
use storage::schema::Column;

/// ⭐ S1: `DROP TABLE [IF EXISTS] t`
pub(crate) fn parse_drop(p: &mut P) -> Result<SqlStmt, String> {
    p.kw("DROP")?;
    if p.try_kw("TRIGGER") {
        // ⭐ compat: DROP TRIGGER [IF EXISTS] name ON t — 吞掉
        return Ok(SqlStmt::DdlStub);
    }
    if p.try_kw("INDEX") {
        // ⭐ compat: DROP INDEX [IF EXISTS] name — 吞掉
        return Ok(SqlStmt::DdlStub);
    }
    p.kw("TABLE")?;
    let _if_exists = p.try_kw("IF") && {
        p.try_kw("NOT");
        p.try_kw("EXISTS");
        true
    };
    // 支持逗号分隔多表 DROP: 只取首表 (其余吞)
    let table = p.table_ident()?;
    while p.try_kw("CASCADE") || p.try_kw("RESTRICT") {}
    if matches!(p.peek(), Some(Tok::Comma)) {
        while !p.peek().is_none() {
            p.i += 1;
        }
    }
    p.done()?;
    Ok(SqlStmt::DropTable { table })
}

/// ⭐ F79: `ALTER TABLE t ADD [COLUMN] [IF NOT EXISTS] name TYPE [NULL|NOT NULL] [DEFAULT v]`.
/// v1 仅支持追加可空列; DROP/MODIFY/RENAME 拒.
/// ⭐ compat: `ALTER TABLE t DROP [COLUMN] c` — 标记删除 (列号/布局不变, 存量零重写).
pub(crate) fn parse_alter(p: &mut P) -> Result<SqlStmt, String> {
    p.kw("ALTER")?;
    p.kw("TABLE")?;
    let table = p.table_ident()?;
    if p.try_kw("SET") {
        p.kw("RESP")?;
        p.kw("ADAPTER")?;
        let enabled = if p.try_kw("ON") {
            true
        } else if p.try_kw("OFF") {
            false
        } else {
            return Err("ALTER TABLE ... SET RESP ADAPTER requires ON or OFF".into());
        };
        p.done()?;
        return Ok(SqlStmt::SetRespRowAdapter { table, enabled });
    }
    if p.try_kw("DROP") {
        p.try_kw("COLUMN"); // 可选
        let name = p.ident()?;
        p.done()?;
        return Ok(SqlStmt::AlterTable {
            table,
            add: None,
            drop: Some(name),
            if_not_exists: false,
        });
    }
    if !p.try_kw("ADD") {
        return Err("only ALTER TABLE ADD COLUMN / DROP COLUMN is supported (v1)".into());
    }
    p.try_kw("COLUMN"); // 可选
    // ⭐ compat: ADD COLUMN IF NOT EXISTS
    let if_not_exists = p.try_kw("IF") && {
        p.try_kw("NOT");
        p.try_kw("EXISTS");
        true
    };
    let name = p.ident()?;
    let (ty, is_serial) = parse_col_type(p)?;
    // 列属性: NULL/NOT NULL/DEFAULT
    let mut nullable = true;
    let mut default: Option<storage::schema::ColDefault> = None;
    if is_serial {
        default = Some(storage::schema::ColDefault::Serial);
    }
    loop {
        if p.try_kw("NOT") {
            p.kw("NULL")?;
            nullable = false;
        } else if p.try_kw("NULL") {
            nullable = true;
        } else if p.try_kw("DEFAULT") {
            // ⭐ PG 兼容: 捕获 DEFAULT 表达式 (由 worker 对新行求值回填)
            default = parse_col_default(p, ty)?;
        } else {
            break;
        }
    }
    // ⭐ compat: NOT NULL 且无 DEFAULT → 旧行无法回填, 保持 v1 拒绝;
    //   有 DEFAULT (如迁移的 NOT NULL DEFAULT false) → 接受 (由 worker 回填默认).
    if !nullable && default.is_none() {
        return Err(
            "ADD COLUMN NOT NULL requires a DEFAULT (v1: cannot backfill existing rows)".into(),
        );
    }
    p.done()?;
    Ok(SqlStmt::AlterTable {
        table,
        add: Some(Column {
            name,
            ty,
            nullable,
            default,
        }),
        drop: None,
        if_not_exists,
    })
}
