//! SQL 入口解析与预处理 (从 parser.rs 拆出).
//! 职责: parse / parse_prepared / 事务属性解析 / LIMIT 参数解析.
use super::super::ast::*;
use super::super::parser_ddl::*;
use super::super::parser_select::*;
use super::super::parser_where::*;
use super::insert::parse_insert;
use super::reader::P;
use super::tokenizer::{MAX_SQL_LEN, Tok, tokenize};

/// 单条 SQL 最多提取的系统变量数 (SELECT @@a, @@b, ... 早返回路径).
const MAX_SYSTEM_VARS: usize = 1024;

pub fn parse(input: &[u8]) -> Result<SqlStmt, String> {
    let (stmt, params) = parse_prepared(input)?;
    if params > 0 {
        return Err("placeholders are not allowed outside prepared statements".into());
    }
    Ok(stmt)
}

/// ⭐ P1: 预处理入口 — 允许 ?/$n 占位符, 返回 (模板, 参数个数).
/// ⭐ v2 (F62): 解析事务属性尾缀 — `[ISOLATION LEVEL <lvl>] [READ ONLY|READ
/// WRITE]` 任意顺序, 逗号可选 (PG/MySQL 两方言均容).
fn parse_txn_attrs(p: &mut P) -> Result<(Option<TxnIso>, Option<bool>), String> {
    let mut iso: Option<TxnIso> = None;
    let mut read_only: Option<bool> = None;
    loop {
        if matches!(p.peek(), Some(Tok::Comma)) {
            p.i += 1;
        }
        if p.try_kw("ISOLATION") {
            p.kw("LEVEL")?;
            iso = Some(if p.try_kw("SERIALIZABLE") {
                TxnIso::Serializable
            } else if p.try_kw("REPEATABLE") {
                p.kw("READ")?;
                TxnIso::Serializable // RR 归并 (本实现中与 SER 等价)
            } else if p.try_kw("READ") {
                // COMMITTED 与 UNCOMMITTED 均归并 RC (PG 同款把 RU 当 RC)
                #[allow(clippy::if_same_then_else)]
                if p.try_kw("COMMITTED") {
                    TxnIso::ReadCommitted
                } else if p.try_kw("UNCOMMITTED") {
                    TxnIso::ReadCommitted
                } else {
                    return Err("expected COMMITTED / UNCOMMITTED".into());
                }
            } else {
                return Err(
                    "expected SERIALIZABLE / REPEATABLE READ / READ COMMITTED / READ UNCOMMITTED"
                        .into(),
                );
            });
        } else if p.try_kw("READ") {
            if p.try_kw("ONLY") {
                read_only = Some(true);
            } else if p.try_kw("WRITE") {
                read_only = Some(false);
            } else {
                return Err("expected ONLY / WRITE after READ".into());
            }
        } else {
            break;
        }
    }
    Ok((iso, read_only))
}

pub fn parse_prepared(input: &[u8]) -> Result<(SqlStmt, u16), String> {
    // 统一入口长度校验: SELECT @@ / SET 等早返回路径不经过 tokenize(), 不能只在
    // tokenize() 内检查, 否则超长输入可绕过 MAX_SQL_LEN.
    if input.len() > MAX_SQL_LEN {
        return Err(format!("SQL statement too long (max {MAX_SQL_LEN} bytes)"));
    }
    let text = std::str::from_utf8(input).map_err(|_| "statement is not valid UTF-8")?;
    let head = text.trim_start();
    // ⭐ F66: `SELECT @@var...` 系统变量探测 (SQLAlchemy 方言初始化发;
    // '@' 不过 tokenizer, tokenize 前拦). 提取 @@ 变量名, 其余忽略.
    {
        if head
            .get(..6)
            .is_some_and(|p| p.eq_ignore_ascii_case("SELECT"))
            && head.contains("@@")
        {
            let mut vars = Vec::new();
            let bytes = head.as_bytes();
            let mut i = 0;
            while i < bytes.len() {
                if bytes[i] == b'@' && i + 1 < bytes.len() && bytes[i + 1] == b'@' {
                    let mut j = i + 2;
                    while j < bytes.len()
                        && (bytes[j].is_ascii_alphanumeric()
                            || bytes[j] == b'_'
                            || bytes[j] == b'.')
                    {
                        j += 1;
                    }
                    if vars.len() >= MAX_SYSTEM_VARS {
                        return Err(format!("too many system variables (max {MAX_SYSTEM_VARS})"));
                    }
                    vars.push(head[i + 2..j].to_string());
                    i = j;
                } else {
                    i += 1;
                }
            }
            if !vars.is_empty() {
                return Ok((SqlStmt::SystemVarStub { vars }, 0));
            }
        }
    }
    // ⭐ P4: SET 语句在 tokenize 前整吞 (驱动噪声如 `SET @@session.autocommit=1`
    // 含 tokenizer 不认识的 '@'; 语义本就忽略)
    // ⭐ v2 (F62): 例外 — SET [SESSION] TRANSACTION ... 剔出解析 (隔离级别标准)
    if head.get(..3).is_some_and(|p| p.eq_ignore_ascii_case("SET"))
        && head[3..].starts_with([' ', '\t', '\n'])
    {
        let rest = head[3..].trim_start();
        let session = rest
            .as_bytes()
            .get(..8)
            .is_some_and(|p| p.eq_ignore_ascii_case(b"SESSION "));
        let body = if session {
            rest[8..].trim_start()
        } else {
            rest
        };
        if body
            .get(..11)
            .is_some_and(|p| p.eq_ignore_ascii_case("TRANSACTION"))
        {
            let toks = tokenize(rest)?;
            let mut p = P {
                toks,
                i: 0,
                next_param: 0,
                saw_question: false,
                saw_dollar: false,
                depth: 0,
                subq_depth: 0,
            };
            let _ = p.try_kw("SESSION");
            p.kw("TRANSACTION")?;
            let (iso, read_only) = parse_txn_attrs(&mut p)?;
            p.done()?;
            if iso.is_none() && read_only.is_none() {
                return Err("SET TRANSACTION: expected ISOLATION LEVEL / READ ONLY".into());
            }
            // MySQL 方言: SET TRANSACTION (无 SESSION) 作用于下一个/当前事务;
            // PG 同形态作用于当前事务 — worker 按 session 标志分流
            return Ok((
                SqlStmt::SetTransaction {
                    iso,
                    read_only,
                    session,
                },
                0,
            ));
        }
        return Ok((SqlStmt::SetStub, 0));
    }
    let toks = tokenize(text)?;
    let mut p = P {
        toks,
        i: 0,
        next_param: 0,
        saw_question: false,
        saw_dollar: false,
        depth: 0,
        subq_depth: 0,
    };
    let stmt = match p.peek() {
        Some(Tok::Ident(s)) if s.eq_ignore_ascii_case("CREATE") => parse_create(&mut p),
        Some(Tok::Ident(s)) if s.eq_ignore_ascii_case("INSERT") => parse_insert(&mut p),
        Some(Tok::Ident(s)) if s.eq_ignore_ascii_case("SELECT") => parse_select(&mut p, true),
        Some(Tok::Ident(s)) if s.eq_ignore_ascii_case("SHOW") => parse_show(&mut p),
        Some(Tok::Ident(s)) if s.eq_ignore_ascii_case("DELETE") => parse_delete(&mut p),
        Some(Tok::Ident(s)) if s.eq_ignore_ascii_case("UPDATE") => parse_update(&mut p),
        Some(Tok::Ident(s)) if s.eq_ignore_ascii_case("DROP") => parse_drop(&mut p),
        Some(Tok::Ident(s)) if s.eq_ignore_ascii_case("ALTER") => parse_alter(&mut p),
        // ⭐ S3: 工具命令
        Some(Tok::Ident(s)) if s.eq_ignore_ascii_case("USE") => {
            p.next()?;
            let db = p.ident()?;
            p.done()?;
            Ok(SqlStmt::Use { db })
        }
        Some(Tok::Ident(s))
            if s.eq_ignore_ascii_case("DESCRIBE") || s.eq_ignore_ascii_case("DESC") =>
        {
            p.next()?;
            let table = p.table_ident()?;
            p.done()?;
            Ok(SqlStmt::Describe { table })
        }
        // SET ... → 全吞忽略 (psql/驱动启动噪声); TRANSACTION 子句已在
        // tokenize 前剔出 (见 parse_prepared 头部)
        Some(Tok::Ident(s)) if s.eq_ignore_ascii_case("SET") => Ok(SqlStmt::SetStub),
        // ⭐ 事务 v1/v2: BEGIN / START TRANSACTION [尾缀] / COMMIT / ROLLBACK [TO]
        Some(Tok::Ident(s)) if s.eq_ignore_ascii_case("BEGIN") => {
            p.next()?;
            let _ = p.try_kw("WORK"); // BEGIN WORK 兼容
            let (iso, read_only) = parse_txn_attrs(&mut p)?;
            p.done()?;
            Ok(SqlStmt::Begin { iso, read_only })
        }
        Some(Tok::Ident(s)) if s.eq_ignore_ascii_case("START") => {
            p.next()?;
            p.kw("TRANSACTION")?;
            let (iso, read_only) = parse_txn_attrs(&mut p)?;
            p.done()?;
            Ok(SqlStmt::Begin { iso, read_only })
        }
        Some(Tok::Ident(s)) if s.eq_ignore_ascii_case("COMMIT") => {
            p.next()?;
            let _ = p.try_kw("WORK");
            p.done()?;
            Ok(SqlStmt::Commit)
        }
        Some(Tok::Ident(s)) if s.eq_ignore_ascii_case("ROLLBACK") => {
            p.next()?;
            let _ = p.try_kw("WORK");
            if p.try_kw("TO") {
                let _ = p.try_kw("SAVEPOINT");
                let name = p.ident()?;
                p.done()?;
                Ok(SqlStmt::RollbackTo { name })
            } else {
                p.done()?;
                Ok(SqlStmt::Rollback)
            }
        }
        // ⭐ v2 (F62): SAVEPOINT / RELEASE
        Some(Tok::Ident(s)) if s.eq_ignore_ascii_case("SAVEPOINT") => {
            p.next()?;
            let name = p.ident()?;
            p.done()?;
            Ok(SqlStmt::Savepoint { name })
        }
        Some(Tok::Ident(s)) if s.eq_ignore_ascii_case("RELEASE") => {
            p.next()?;
            let _ = p.try_kw("SAVEPOINT");
            let name = p.ident()?;
            p.done()?;
            Ok(SqlStmt::Release { name })
        }
        _ => Err("expected CREATE / INSERT / SELECT / DELETE / UPDATE / DROP / USE / DESCRIBE / SET / BEGIN / COMMIT / ROLLBACK / SAVEPOINT".into()),
    }?;
    Ok((stmt, p.next_param))
}

/// ⭐ PG 兼容 (LIMIT/OFFSET $n): 解析 limit 字面量或其参数索引, bind 后填真实值.
/// 参数值支持 Int / Str (数字串).
pub(super) fn resolve_limit(
    lit: Option<u32>,
    param: Option<u16>,
    params: &[SqlValue],
) -> Result<Option<u32>, String> {
    if let Some(i) = param {
        let v = params
            .get(i as usize)
            .ok_or_else(|| format!("missing parameter {}", i + 1))?;
        match v {
            SqlValue::Int(x) => u32::try_from(*x)
                .map(Some)
                .map_err(|_| format!("LIMIT/OFFSET out of range: {x}")),
            SqlValue::Str(s) => {
                let s = String::from_utf8_lossy(s).trim().to_string();
                s.parse::<u32>()
                    .map(Some)
                    .map_err(|_| format!("bad LIMIT/OFFSET {s}"))
            }
            other => Err(format!("LIMIT/OFFSET must be integer, got {other:?}")),
        }
    } else {
        Ok(lit)
    }
}
