// 谓词树/条件/JOIN 条件.
use super::value::{CmpOp, SqlValue};

/// 单个 WHERE 条件 `col op lit` (AND 连接).
#[derive(Debug, Clone, PartialEq)]
pub struct Cond {
    pub col: String,
    pub op: CmpOp,
    pub val: SqlValue,
    /// ⭐ S2: 仅 In 使用 (非空); 其它算子恒空.
    pub set: Vec<SqlValue>,
    /// `IS [NOT] NULL` 的显式标记；普通 `= NULL` / `<> NULL` 必须保持 UNKNOWN。
    pub is_null_check: bool,
}

/// ⭐ F71 (子查询): EXISTS 哨兵列名 — 真实列名不可为空, 以此区分 EXISTS(无列)
/// 与 scalar/IN(有列) 子查询叶子. 折叠前临时存在, 折叠后消失.
pub const EXISTS_SENTINEL_COL: &str = "";

/// ⭐ F69: 谓词表达式树 (AND/OR/NOT/括号) — 泛型于叶子类型 C.
/// WHERE 用 `Pred<Cond>`, JOIN WHERE 用 `Pred<JoinCond>`, HAVING 用下标域叶子.
/// 无 WHERE = `And(vec![])` (恒真).
#[derive(Debug, Clone, PartialEq)]
pub enum Pred<C> {
    Leaf(C),
    And(Vec<Pred<C>>),
    Or(Vec<Pred<C>>),
    Not(Box<Pred<C>>),
}

impl<C> Pred<C> {
    /// 纯 leaf 合取 (无 Or/Not) → Some(平铺叶子); 含 Or/Not → None.
    /// 供索引界推导/下推/bloom 等 AND-优化路径提取平铺列表.
    pub fn as_conjuncts(&self) -> Option<Vec<&C>> {
        match self {
            Pred::Leaf(c) => Some(vec![c]),
            Pred::And(v) => {
                let mut out = Vec::new();
                for p in v {
                    out.extend(p.as_conjuncts()?);
                }
                Some(out)
            }
            Pred::Or(_) | Pred::Not(_) => None,
        }
    }

    /// 全部叶子 (不论结构; 覆盖索引列名收集用).
    pub fn leaves(&self) -> Vec<&C> {
        match self {
            Pred::Leaf(c) => vec![c],
            Pred::And(v) | Pred::Or(v) => v.iter().flat_map(|p| p.leaves()).collect(),
            Pred::Not(b) => b.leaves(),
        }
    }

    /// 恒真 (空 AND) — 等价于无 WHERE.
    pub fn is_true(&self) -> bool {
        matches!(self, Pred::And(v) if v.is_empty())
    }

    /// 递归换叶子类型 (Cond → JoinCond 复用).
    pub fn map<D>(&self, f: &impl Fn(&C) -> D) -> Pred<D> {
        match self {
            Pred::Leaf(c) => Pred::Leaf(f(c)),
            Pred::And(v) => Pred::And(v.iter().map(|p| p.map(f)).collect()),
            Pred::Or(v) => Pred::Or(v.iter().map(|p| p.map(f)).collect()),
            Pred::Not(b) => Pred::Not(Box::new(b.map(f))),
        }
    }

    /// 递归换叶子 (可失败; bind_params 占位符替换用).
    pub fn try_map<D, E>(&self, f: &impl Fn(&C) -> Result<D, E>) -> Result<Pred<D>, E> {
        Ok(match self {
            Pred::Leaf(c) => Pred::Leaf(f(c)?),
            Pred::And(v) => Pred::And(v.iter().map(|p| p.try_map(f)).collect::<Result<_, _>>()?),
            Pred::Or(v) => Pred::Or(v.iter().map(|p| p.try_map(f)).collect::<Result<_, _>>()?),
            Pred::Not(b) => Pred::Not(Box::new(b.try_map(f)?)),
        })
    }
}

/// ⭐ F67 (JOIN): 限定列名 `[表/别名.]列`. qualifier=None 表示未限定.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QualCol {
    pub qualifier: Option<String>,
    pub col: String,
}

impl QualCol {
    /// 按首个 `.` 拆 (tokenizer 把 `u.id` 当单 Ident); 无点 → qualifier None.
    pub fn parse(s: &str) -> QualCol {
        match s.split_once('.') {
            Some((q, c)) => QualCol {
                qualifier: Some(q.to_string()),
                col: c.to_string(),
            },
            None => QualCol {
                qualifier: None,
                col: s.to_string(),
            },
        }
    }
}

/// ⭐ F67/F68 (JOIN): JOIN 种类.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JoinKind {
    Inner,
    Left,
    /// ⭐ F68: 未匹配右行补左 NULL.
    Right,
    /// ⭐ F68: 双侧未匹配都补 NULL.
    Full,
    /// ⭐ F68: 笛卡尔积 (无 ON).
    Cross,
}

/// ⭐ F68 (JOIN): 表引用 `表名 [AS] 别名` (无别名时 alias = 表名).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableRef {
    pub table: String,
    pub alias: String,
}

/// ⭐ F68 (JOIN): 单个 ON 谓词. Eq 供组合 hash 键; Cmp = 非等值 col-col 残余.
#[derive(Debug, Clone, PartialEq)]
pub enum OnPred {
    Eq(QualCol, QualCol),
    Cmp {
        left: QualCol,
        op: CmpOp,
        right: QualCol,
    },
}

/// ⭐ F68 (JOIN): 一个 JOIN 子句 (左深链中的一步). CROSS 时 on 空.
#[derive(Debug, Clone, PartialEq)]
pub struct JoinClause {
    pub kind: JoinKind,
    pub table: TableRef,
    pub on: Vec<OnPred>,
}

/// ⭐ F67 (JOIN): 投影项 (v1 无聚合/输出别名). 空 items = `*`.
#[derive(Debug, Clone, PartialEq)]
pub enum JoinItem {
    Col(QualCol),
}

/// ⭐ F67 (JOIN): WHERE 条件 `限定列 op 字面量` (复用 CmpOp/SqlValue).
#[derive(Debug, Clone, PartialEq)]
pub struct JoinCond {
    pub col: QualCol,
    pub op: CmpOp,
    pub val: SqlValue,
    pub set: Vec<SqlValue>,
    pub is_null_check: bool,
}
