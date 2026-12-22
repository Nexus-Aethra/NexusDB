// CREATE TABLE 定义解析 (列/约束/选项); 收尾构建 schema 见 create_table_tail.
use super::super::ast::*;
use super::super::parser::{P, Tok};
use super::col_type::parse_col_type;
use super::create_table_tail::finish_create_table;
use super::helpers::{FkDefRaw, ident_or_str, parse_col_default, parse_fk_action, read_col_list};
use storage::schema::Column;

pub(super) fn parse_create_table(p: &mut P) -> Result<SqlStmt, String> {
    p.kw("TABLE")?;
    // ⭐ IF NOT EXISTS: `CREATE TABLE IF NOT EXISTS t (...)` — 表已存在时静默跳过
    let if_not_exists = if p.try_kw("IF") {
        p.kw("NOT")?;
        p.kw("EXISTS")?;
        true
    } else {
        false
    };
    let table = p.table_ident()?;
    p.expect(&Tok::LParen, "(")?;

    let mut columns: Vec<Column> = Vec::new();
    let mut pk: Option<u16> = None;
    let mut pk_name: Option<String> = None; // ⭐ F76: 表级 PRIMARY KEY (col)
    let mut index_names: Vec<String> = Vec::new();
    let mut unique_names: Vec<String> = Vec::new(); // ⭐ O3
    let mut global_unique_names: Vec<String> = Vec::new(); // ⭐ F65
    let mut composite_unique_names: Vec<Vec<String>> = Vec::new(); // ⭐ PG 兼容 (FMT_VER 7)
    let mut fks: Vec<FkDefRaw> = Vec::new(); // ⭐ PG 兼容 (FMT_VER 8): 外键 (列级+表级)
    loop {
        if p.try_kw("INDEX") {
            p.expect(&Tok::LParen, "(")?;
            index_names.push(p.ident()?);
            p.expect(&Tok::RParen, ")")?;
        } else if p.try_kw("CONSTRAINT") {
            // ⭐ F76: CONSTRAINT [name] <PRIMARY KEY|UNIQUE|FOREIGN KEY> — 吃可选名后
            // continue 重进循环, 由下方 PRIMARY/UNIQUE/FOREIGN 分支处理实体
            if !matches!(p.peek(), Some(Tok::Ident(s)) if
                s.eq_ignore_ascii_case("PRIMARY") || s.eq_ignore_ascii_case("UNIQUE")
                    || s.eq_ignore_ascii_case("FOREIGN") || s.eq_ignore_ascii_case("KEY"))
            {
                let _ = p.ident()?; // 约束名
            }
            continue;
        } else if p.try_kw("PRIMARY") {
            p.kw("KEY")?;
            let cols = read_col_list(p)?;
            pk_name = cols.into_iter().next(); // v1 单列 pk (复合取首列)
        } else if p.try_kw("UNIQUE") {
            p.try_kw("KEY");
            // 可选索引名 (非左括号时)
            if p.peek() != Some(&Tok::LParen) {
                let _ = p.ident()?;
            }
            let cols = read_col_list(p)?;
            if cols.len() == 1 {
                unique_names.push(cols[0].clone());
            } else {
                // ⭐ PG 兼容 (FMT_VER 7): 复合 UNIQUE → 整组保留 (schema 拼 key 唯一)
                composite_unique_names.push(cols);
            }
        } else if p.try_kw("KEY") {
            if p.peek() != Some(&Tok::LParen) {
                let _ = p.ident()?;
            }
            let cols = read_col_list(p)?;
            if let Some(c) = cols.into_iter().next() {
                index_names.push(c);
            }
        } else if p.try_kw("FOREIGN") {
            // ⭐ PG 兼容 (FMT_VER 8): 表级外键 FOREIGN KEY (col) REFERENCES t(col) [ON ...]
            p.kw("KEY")?;
            let cols = read_col_list(p)?;
            p.kw("REFERENCES")?;
            let ref_table = p.ident()?;
            let ref_cols = if p.peek() == Some(&Tok::LParen) {
                read_col_list(p)?
            } else {
                Vec::new()
            };
            let action = parse_fk_action(p)?;
            // v1: 单列外键 (复合外键取首列)
            if let Some(c) = cols.into_iter().next() {
                fks.push(FkDefRaw {
                    col: c,
                    ref_table,
                    ref_col: ref_cols
                        .into_iter()
                        .next()
                        .unwrap_or_else(|| "id".to_string()),
                    action,
                });
            }
        } else if p.try_kw("CHECK") {
            // ⭐ 审计 P1-3 (2026-10-17): CHECK 约束 v1 不强制, 但**不再静默** —
            // 旧实现括号深度计数后直接丢弃, 用户以为约束生效 (实际从不校验).
            // 现在: 表达式仍吞掉 (保持既有迁移可跑), 但每条 CHECK 打一条 WARN.
            if p.peek() == Some(&Tok::LParen) {
                p.next()?;
                let mut depth = 1;
                while depth > 0 {
                    match p.next()? {
                        Tok::LParen => depth += 1,
                        Tok::RParen => depth -= 1,
                        _ => {}
                    }
                }
                nlog::warn!(
                    "sql",
                    "table CHECK constraint parsed but NOT enforced (v1 limitation)"
                );
            }
        } else {
            let name = p.ident()?;
            let (ty, is_serial) = parse_col_type(p)?;
            let mut nullable = true;
            let mut is_pk = false;
            let mut default: Option<storage::schema::ColDefault> = None;
            if is_serial {
                // ⭐ PG 兼容 (portal): SERIAL/BIGSERIAL → 自动递增默认值
                default = Some(storage::schema::ColDefault::Serial);
            }
            loop {
                if p.try_kw("PRIMARY") {
                    p.kw("KEY")?;
                    is_pk = true;
                    nullable = false;
                } else if p.try_kw("NOT") {
                    p.kw("NULL")?;
                    nullable = false;
                } else if p.try_kw("GLOBAL") {
                    // ⭐ F65: 列级 GLOBAL UNIQUE = 跨 shard 全局唯一 (email-shard 占坑)
                    p.kw("UNIQUE")?;
                    global_unique_names.push(name.clone());
                    nullable = false;
                } else if p.try_kw("UNIQUE") {
                    // ⭐ O3: 列级 UNIQUE = 自动建唯一索引 (隐含 NOT NULL —
                    // NULL 不入索引, 无法参与唯一性, 直接拒绝更诚实)
                    unique_names.push(name.clone());
                    nullable = false;
                } else if p.try_kw("AUTO_INCREMENT") || p.try_kw("AUTOINCREMENT") {
                    // ⭐ F76: 吃 AUTO_INCREMENT (v1 不做服务端自增; ORM 提供显式 id)
                } else if p.try_kw("DEFAULT") {
                    // ⭐ PG 兼容: 捕获 DEFAULT 表达式 → Column.default
                    default = parse_col_default(p, ty)?;
                } else if p.try_kw("COMMENT") {
                    // ⭐ F76: 吃 COMMENT '…'
                    let _ = p.value()?;
                } else if p.try_kw("REFERENCES") {
                    // ⭐ PG 兼容 (FMT_VER 8): 列级外键 `REFERENCES t (c) [ON DELETE ...]`
                    let ref_table = p.ident()?;
                    let ref_col = if p.peek() == Some(&Tok::LParen) {
                        p.next()?;
                        let c = p.ident()?;
                        p.expect(&Tok::RParen, ")")?;
                        c
                    } else {
                        // PG: REFERENCES t (无列) → 引用 t 的主键 (v1 记名 "id" 占位,
                        // 级联时按引用表实际 pk 列解析)
                        "id".to_string()
                    };
                    let action = parse_fk_action(p)?;
                    fks.push(FkDefRaw {
                        col: name.clone(),
                        ref_table,
                        ref_col,
                        action,
                    });
                } else if p.try_kw("CHECK") {
                    // ⭐ 审计 P1-3 (2026-10-17): 同表级 CHECK — 不强制但显式告警
                    if p.peek() == Some(&Tok::LParen) {
                        p.next()?;
                        let mut depth = 1;
                        while depth > 0 {
                            match p.next()? {
                                Tok::LParen => depth += 1,
                                Tok::RParen => depth -= 1,
                                _ => {}
                            }
                        }
                        nlog::warn!(
                            "sql",
                            "column CHECK constraint parsed but NOT enforced (v1 limitation)"
                        );
                    }
                } else {
                    break;
                }
            }
            if is_pk {
                if pk.is_some() {
                    return Err("multiple PRIMARY KEY".into());
                }
                pk = Some(columns.len() as u16);
            }
            columns.push(Column {
                name,
                ty,
                nullable,
                default,
            });
        }
        match p.next()? {
            Tok::Comma => continue,
            Tok::RParen => break,
            other => return Err(format!("expected ',' or ')', got {other:?}")),
        }
    }
    // Optional table options: PAGE_SIZE=..., DEFAULT CHARSET=..., CHARSET=... .
    // All tables use segment_v2; storage format selection is not accepted.
    let mut page_size: Option<u16> = None;
    loop {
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
            page_size = Some(n);
        } else if p.try_kw("DEFAULT") {
            if p.try_kw("CHARSET") || p.try_kw("CHARACTER") {
                let _ = p.try_kw("SET");
                if p.peek() == Some(&Tok::Eq) {
                    let _ = p.next()?;
                }
                let _ = ident_or_str(p)?;
            } else {
                return Err("expected CHARSET/CHARACTER after DEFAULT".into());
            }
        } else if p.try_kw("CHARSET") {
            if p.peek() == Some(&Tok::Eq) {
                let _ = p.next()?;
            }
            let _ = ident_or_str(p)?;
        } else {
            break;
        }
    }
    p.done()?;

    finish_create_table(
        table,
        columns,
        pk,
        pk_name,
        index_names,
        unique_names,
        global_unique_names,
        composite_unique_names,
        fks,
        if_not_exists,
        page_size,
    )
}
