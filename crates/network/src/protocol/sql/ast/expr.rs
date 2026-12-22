// 聚合/投影/标量表达式.
use super::value::SqlValue;

/// ⭐ G1 (F63): 聚合函数.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AggFn {
    Count,
    Sum,
    Avg,
    Min,
    Max,
}

impl AggFn {
    /// 输出列 label (与 HAVING/ORDER BY 匹配规则同源: 大写函数名 + 原列名).
    pub fn label(&self, col: Option<&str>) -> String {
        let name = match self {
            AggFn::Count => "COUNT",
            AggFn::Sum => "SUM",
            AggFn::Avg => "AVG",
            AggFn::Min => "MIN",
            AggFn::Max => "MAX",
        };
        format!("{name}({})", col.unwrap_or("*"))
    }
}

/// ⭐ G1 (F63): SELECT 投影项 — 纯列或聚合函数. ⭐ F76: 可带输出列别名 (AS).
#[derive(Debug, Clone, PartialEq)]
pub enum SelectItem {
    Col {
        name: String,
        alias: Option<String>,
    },
    /// arg = None 仅 COUNT(*). ⭐ F77: distinct = COUNT(DISTINCT col). ⭐ F78: arg 可为表达式.
    Agg {
        func: AggFn,
        arg: Option<ScalarExpr>,
        distinct: bool,
        alias: Option<String>,
    },
    /// ⭐ compat: 标量函数投影 (NOW()/version()) — worker 渲染常量.
    ScalarFn {
        name: String,
    },
    /// ⭐ 审计 P3 (2026-10-17): 顶层字面量投影 (`SELECT 1` / `SELECT 'a', 2`)
    /// — 存活探针/驱动初始化常用语句. 常量单行, 无 FROM.
    Lit {
        val: SqlValue,
        alias: Option<String>,
    },
    /// ⭐ compat: 表达式投影 (JSONB 取字段 j->'a' / j->>'a', v1 仅列+常量键).
    Expr {
        expr: ScalarExpr,
        alias: Option<String>,
    },
}

/// ⭐ F78: 算术运算符.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ArithOp {
    Add,
    Sub,
    Mul,
    Div,
}

impl ArithOp {
    fn sym(self) -> &'static str {
        match self {
            ArithOp::Add => "+",
            ArithOp::Sub => "-",
            ArithOp::Mul => "*",
            ArithOp::Div => "/",
        }
    }
}

/// ⭐ F78: 聚合内标量表达式 (列引用 / 字面量 / 二元算术 / JSONB 取字段).
#[derive(Debug, Clone, PartialEq)]
pub enum ScalarExpr {
    Col(String),
    Lit(SqlValue),
    Bin {
        op: ArithOp,
        l: Box<ScalarExpr>,
        r: Box<ScalarExpr>,
    },
    /// ⭐ compat: JSONB 取字段 `base->key` (as_text=false) / `base->>key` (as_text=true).
    /// 仅支持 base=列 + key=字符串字面量 (v1).
    JsonGet {
        base: Box<ScalarExpr>,
        key: Box<ScalarExpr>,
        as_text: bool,
    },
    /// ⭐ PG 兼容 (UPDATE SET): 一元 `NOT expr` (布尔取反; SET 表达式 RHS).
    Not(Box<ScalarExpr>),
}

impl ScalarExpr {
    /// 原文重建 (聚合 label / HAVING/ORDER 匹配用).
    pub fn render(&self) -> String {
        match self {
            ScalarExpr::Col(c) => c.clone(),
            ScalarExpr::Lit(v) => match v {
                SqlValue::Int(i) => i.to_string(),
                SqlValue::Float(f) => f.to_string(),
                SqlValue::Str(b) => format!("'{}'", String::from_utf8_lossy(b)),
                _ => "?".to_string(),
            },
            ScalarExpr::Bin { op, l, r } => format!("{} {} {}", l.render(), op.sym(), r.render()),
            ScalarExpr::JsonGet { base, key, as_text } => {
                format!(
                    "{} {} {}",
                    base.render(),
                    if *as_text { "->>" } else { "->" },
                    key.render()
                )
            }
            ScalarExpr::Not(e) => format!("NOT {}", e.render()),
        }
    }
    /// 是否单一裸列引用 (COUNT(DISTINCT col) / 单列聚合退化判定).
    pub fn as_col(&self) -> Option<&str> {
        match self {
            ScalarExpr::Col(c) => Some(c),
            _ => None,
        }
    }
    /// 收集所有列引用 (只读, 供绑定/校验).
    pub fn for_each_col<F: FnMut(&str)>(&self, f: &mut F) {
        match self {
            ScalarExpr::Col(c) => f(c),
            ScalarExpr::Lit(_) => {}
            ScalarExpr::Bin { l, r, .. } => {
                l.for_each_col(f);
                r.for_each_col(f);
            }
            ScalarExpr::JsonGet { base, key, .. } => {
                base.for_each_col(f);
                key.for_each_col(f);
            }
            ScalarExpr::Not(e) => e.for_each_col(f),
        }
    }
    /// 就地改写所有列名 (供 strip_qual 剥表限定前缀).
    pub fn for_each_col_mut<F: FnMut(&mut String)>(&mut self, f: &mut F) {
        match self {
            ScalarExpr::Col(c) => f(c),
            ScalarExpr::Lit(_) => {}
            ScalarExpr::Bin { l, r, .. } => {
                l.for_each_col_mut(f);
                r.for_each_col_mut(f);
            }
            ScalarExpr::JsonGet { base, key, .. } => {
                base.for_each_col_mut(f);
                key.for_each_col_mut(f);
            }
            ScalarExpr::Not(e) => e.for_each_col_mut(f),
        }
    }
}

impl SelectItem {
    /// ⭐ F76: 输出列名 — alias 优先, 否则列名 / 聚合 label / 表达式原文.
    pub fn out_name(&self) -> String {
        match self {
            SelectItem::ScalarFn { name } => name.clone(),
            SelectItem::Lit { val, alias } => alias.clone().unwrap_or_else(|| format!("{val:?}")),
            SelectItem::Col { name, alias } => alias.clone().unwrap_or_else(|| name.clone()),
            SelectItem::Agg {
                func,
                arg,
                distinct,
                alias,
            } => alias.clone().unwrap_or_else(|| {
                let inner = match arg {
                    None => "*".to_string(),
                    Some(e) => e.render(),
                };
                let fname = func.label(None).trim_end_matches("(*)").to_string();
                if *distinct {
                    format!("{fname}(DISTINCT {inner})")
                } else {
                    format!("{fname}({inner})")
                }
            }),
            SelectItem::Expr { expr, alias } => alias.clone().unwrap_or_else(|| expr.render()),
        }
    }
}
