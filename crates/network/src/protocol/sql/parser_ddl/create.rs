// CREATE 分发与索引/扩展/触发器/数据库等简单分支; CREATE TABLE 见 create_table.
use super::super::ast::*;
use super::super::parser::{P, Tok};
use super::create_table::parse_create_table;
use super::helpers::read_col_list;

pub(crate) fn parse_create(p: &mut P) -> Result<SqlStmt, String> {
    p.kw("CREATE")?;
    // ⭐ compat: CREATE OR REPLACE FUNCTION — 吞掉 (v1 不做触发器/函数)
    if p.try_kw("OR") {
        p.kw("REPLACE")?;
        p.kw("FUNCTION")?;
        return Ok(SqlStmt::DdlStub);
    }
    if p.try_kw("INDEX") {
        // CREATE [UNIQUE] INDEX [IF NOT EXISTS] name ON t (col, ...) [WHERE ...]
        p.try_kw("UNIQUE");
        let if_not_exists = if p.try_kw("IF") {
            p.kw("NOT")?;
            p.kw("EXISTS")?;
            true
        } else {
            false
        };
        let _ = p.ident()?; // 索引名 (吞)
        p.kw("ON")?;
        let table = p.table_ident()?;
        let cols = read_col_list(p)?;
        // 吞可选 WHERE 部分索引 (至语句结束)
        if p.try_kw("WHERE") {
            while !p.peek().is_none() {
                p.i += 1;
            }
        }
        p.done()?;
        return Ok(SqlStmt::CreateIndex {
            table,
            cols,
            if_not_exists,
        });
    }
    if p.try_kw("EXTENSION") {
        // CREATE EXTENSION [IF NOT EXISTS] "name" — 吞掉 (uuid-ossp 等)
        let _ = p.try_kw("IF");
        let _ = p.try_kw("NOT");
        let _ = p.try_kw("EXISTS");
        let _ = p.ident()?; // 扩展名 (含双引号已去)
        p.done()?;
        return Ok(SqlStmt::DdlStub);
    }
    if p.try_kw("TRIGGER") {
        // CREATE TRIGGER name ... — 吞掉
        return Ok(SqlStmt::DdlStub);
    }
    if p.try_kw("DATABASE") {
        // ⭐ PG 兼容: CREATE DATABASE name [PAGE_SIZE=n] — 真实建库 (worker 走 shard 2PC)
        let name = p.ident()?;
        let mut page_size = None;
        if p.try_kw("PAGE_SIZE") {
            if p.peek() == Some(&Tok::Eq) {
                let _ = p.next()?;
            }
            let n = match p.next()? {
                Tok::Num(n) => n
                    .parse::<u16>()
                    .map_err(|_| format!("bad page size: {n}"))?,
                other => return Err(format!("expected page size number, got {other:?}")),
            };
            if !storage::SUPPORTED_PAGE_SIZES.contains(&n) {
                return Err(format!("unsupported page size: {n}"));
            }
            page_size = Some(n);
        }
        p.done()?;
        return Ok(SqlStmt::CreateDb { name, page_size });
    }
    if p.try_kw("SEQUENCE") || p.try_kw("TYPE") {
        return Ok(SqlStmt::DdlStub);
    }
    parse_create_table(p)
}
