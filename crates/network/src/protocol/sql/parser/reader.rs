//! SQL 解析顺序读取器 (从 parser.rs 拆出).
//! 职责: P 游标、递归深度保护、token 读取与基础语法辅助.
use super::super::ast::*;
use super::tokenizer::Tok;

/// ⭐ 2026-10-17 (审计新 P1-10): 解析递归深度上限. WHERE 括号/子查询/
/// NOT 前缀均为递归下降, 无限制时数万个 `(` 即可打爆线程栈 (网络 worker
/// 栈可能仅 2MB) — 一条 SQL 的远程 DoS. 128 层对合法查询 (含 ORM 生成)
/// 有大量余量, 最坏栈占用 ~几百 KB.
pub(crate) const MAX_PARSE_DEPTH: u32 = 128;

/// ⭐ 子查询嵌套上限 (比括号更严): 每层要跑完整 select 解析链, 帧代价高,
/// 128 层即可超出 2MB 线程栈. 32 层对合法查询 (含 ORM) 仍极端宽松.
pub(crate) const MAX_SUBQUERY_DEPTH: u32 = 32;

pub(crate) struct P {
    pub(crate) toks: Vec<Tok>,
    pub(crate) i: usize,
    /// ⭐ P1: `?` 自动编号计数.
    pub(crate) next_param: u16,
    /// ⭐ P1: 占位符风格混用检测 (?/$ 二选一).
    pub(crate) saw_question: bool,
    pub(crate) saw_dollar: bool,
    /// ⭐ 2026-10-17 (审计新 P1-10): 当前递归深度 (见 MAX_PARSE_DEPTH).
    pub(crate) depth: u32,
    /// ⭐ 2026-10-17 (审计新 P1-10): 子查询嵌套深度 (见 MAX_SUBQUERY_DEPTH).
    pub(crate) subq_depth: u32,
}

impl P {
    /// ⭐ 2026-10-17 (审计新 P1-10): 进入一层递归解析. 超深返回错误
    /// (调用方随之 abort 整条语句的解析 — 显式失败, 不是栈溢出崩溃).
    pub(crate) fn enter_rec(&mut self) -> Result<(), String> {
        self.depth += 1;
        if self.depth > MAX_PARSE_DEPTH {
            return Err(format!(
                "SQL expression nesting too deep (max {MAX_PARSE_DEPTH} levels)"
            ));
        }
        Ok(())
    }

    /// 退出一层递归解析 (错误路径上不调用亦可 — 整条语句随之 abort).
    pub(crate) fn leave_rec(&mut self) {
        self.depth = self.depth.saturating_sub(1);
    }

    /// ⭐ 进入一层子查询解析 (EXISTS/派生表). 独立计数器 + 更严上限:
    /// 每层跑完整 select 链, 帧代价远高于括号.
    pub(crate) fn enter_subq(&mut self) -> Result<(), String> {
        self.subq_depth += 1;
        if self.subq_depth > MAX_SUBQUERY_DEPTH {
            return Err(format!(
                "SQL subquery nesting too deep (max {MAX_SUBQUERY_DEPTH} levels)"
            ));
        }
        Ok(())
    }

    /// 退出一层子查询解析.
    pub(crate) fn leave_subq(&mut self) {
        self.subq_depth = self.subq_depth.saturating_sub(1);
    }

    pub(crate) fn peek(&self) -> Option<&Tok> {
        self.toks.get(self.i)
    }

    /// ⭐ PG 兼容: 第 i+1 个 token 是否为 `(` (区分 `version(` 函数 vs `version` 列).
    pub(crate) fn peek2_is_lparen(&self) -> bool {
        matches!(self.toks.get(self.i + 1), Some(Tok::LParen))
    }

    pub(crate) fn next(&mut self) -> Result<Tok, String> {
        let idx = self.i;
        let slot = self
            .toks
            .get_mut(idx)
            .ok_or("unexpected end of statement")?;
        // 移出 token 而非 clone; 已消费位置填 Consumed 占位 (不会再次被读取).
        let t = std::mem::replace(slot, Tok::Consumed);
        self.i = idx + 1;
        Ok(t)
    }

    /// 消费一个关键字 (大小写不敏感), 不匹配报错.
    pub(crate) fn kw(&mut self, want: &str) -> Result<(), String> {
        match self.next()? {
            Tok::Ident(s) if s.eq_ignore_ascii_case(want) => Ok(()),
            other => Err(format!("expected {want}, got {other:?}")),
        }
    }

    /// 试探关键字: 匹配则消费返回 true.
    /// ⭐ G1 (F63): 比较算子 (HAVING 用, 与 WHERE 同集去 IN/BETWEEN/LIKE).
    pub(crate) fn cmp_op(&mut self) -> Result<CmpOp, String> {
        match self.next()? {
            Tok::Eq => Ok(CmpOp::Eq),
            Tok::Gt => Ok(CmpOp::Gt),
            Tok::Ge => Ok(CmpOp::Ge),
            Tok::Lt => Ok(CmpOp::Lt),
            Tok::Le => Ok(CmpOp::Le),
            Tok::Ne => Ok(CmpOp::Ne),
            other => Err(format!("expected comparison operator, got {other:?}")),
        }
    }

    pub(crate) fn try_kw(&mut self, want: &str) -> bool {
        if let Some(Tok::Ident(s)) = self.peek()
            && s.eq_ignore_ascii_case(want)
        {
            self.i += 1;
            return true;
        }
        false
    }

    pub(crate) fn ident(&mut self) -> Result<String, String> {
        match self.next()? {
            Tok::Ident(s) => Ok(s),
            other => Err(format!("expected identifier, got {other:?}")),
        }
    }

    /// ⭐ F76: 表位置标识符 — 读 ident, **保留 `db.tbl` 限定名原样**.
    ///
    /// 2026-10-16 (审计新 P0-3): 旧实现在此静默剥离 db 限定前缀, 导致
    /// `USE app; SELECT * FROM otherdb.users` 按当前库解析 — 读返回错误库
    /// 的数据, 写污染当前库, 且无日志无指标. 现由 worker 侧
    /// `sql_dbqual::normalize_stmt_tables` 统一校验 (同库剥离/跨库显式报错).
    pub(crate) fn table_ident(&mut self) -> Result<String, String> {
        self.ident()
    }

    pub(crate) fn expect(&mut self, want: &Tok, what: &str) -> Result<(), String> {
        let t = self.next()?;
        if &t == want {
            Ok(())
        } else {
            Err(format!("expected {what}, got {t:?}"))
        }
    }

    pub(crate) fn value(&mut self) -> Result<SqlValue, String> {
        match self.next()? {
            Tok::Num(n) => {
                if n.contains('.') {
                    n.parse::<f64>()
                        .map(SqlValue::Float)
                        .map_err(|_| format!("bad number {n}"))
                } else {
                    n.parse::<i64>()
                        .map(SqlValue::Int)
                        .map_err(|_| format!("bad integer {n}"))
                }
            }
            Tok::Str(s) => Ok(SqlValue::Str(s)),
            // ⭐ F80: NULL / TRUE / FALSE / 时间前缀字面量 DATE|TIME|TIMESTAMP|DATETIME '...'
            Tok::Ident(s) => {
                match s.to_ascii_uppercase().as_str() {
                    "NULL" => Ok(SqlValue::Null),
                    "TRUE" => Ok(SqlValue::Int(1)),
                    "FALSE" => Ok(SqlValue::Int(0)),
                    "DATE" | "TIME" | "TIMESTAMP" | "DATETIME"
                        if matches!(self.peek(), Some(Tok::Str(_))) =>
                    {
                        // 前缀标注: 内层字符串按目标列 ColType 在 worker 解析
                        match self.next()? {
                            Tok::Str(b) => Ok(SqlValue::Str(b)),
                            _ => unreachable!(),
                        }
                    }
                    _ => Err(format!("expected literal, got identifier {s}")),
                }
            }
            // ⭐ P1: 占位符 → Param (0-based; ?/$ 混用报错)
            Tok::Question => {
                if self.saw_dollar {
                    return Err("cannot mix ? and $n placeholders".into());
                }
                self.saw_question = true;
                let idx = self.next_param;
                self.next_param += 1;
                Ok(SqlValue::Param(idx))
            }
            Tok::Dollar(n) => {
                if self.saw_question {
                    return Err("cannot mix ? and $n placeholders".into());
                }
                self.saw_dollar = true;
                self.next_param = self.next_param.max(n);
                Ok(SqlValue::Param(n - 1))
            }
            other => Err(format!("expected literal, got {other:?}")),
        }
    }

    pub(crate) fn done(&self) -> Result<(), String> {
        if self.i == self.toks.len() {
            Ok(())
        } else {
            Err(format!(
                "trailing tokens after statement: {:?}",
                &self.toks[self.i..]
            ))
        }
    }

    /// ⭐ F71: 仅顶层语句校验尾部无残余 token; 子查询 (top=false) 不校验.
    pub(crate) fn done_if(&self, top: bool) -> Result<(), String> {
        if top { self.done() } else { Ok(()) }
    }

    /// ⭐ F71: 当前是 `( SELECT` (子查询开头), 区分于 `(` 分组/字面量列表.
    pub(crate) fn peek_paren_select(&self) -> bool {
        self.peek() == Some(&Tok::LParen)
            && matches!(self.toks.get(self.i + 1), Some(Tok::Ident(s)) if s.eq_ignore_ascii_case("SELECT"))
    }
}
