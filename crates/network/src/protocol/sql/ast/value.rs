// SQL 值/比较算子.
use super::expr::ScalarExpr;
use super::stmt::SqlStmt;

/// SQL 字面量 (类型转换在 worker 按 schema 列类型做).
#[derive(Debug, Clone, PartialEq)]
pub enum SqlValue {
    Int(i64),
    Float(f64),
    Str(Vec<u8>),
    Null,
    /// ⭐ P1: 预处理占位符 (`?` 按序 / `$n` 显式, 0-based); 执行前必经
    /// bind_params 替换, 泄漏到执行层是 bug (sql_to_col 防御报错).
    Param(u16),
    /// ⭐ F71 (子查询): 非关联子查询占位 (scalar / IN / EXISTS 内层 SELECT).
    /// worker dispatch 前必经子查询折叠替换为字面量, 泄漏到执行层是 bug
    /// (sql_to_col 防御报错). 与 Param 同构的“执行前必解”占位.
    Subquery(Box<SqlStmt>),
    /// ⭐ F74 (关联子查询): 列引用 `[表/别名.]列` — 仅出现在内层
    /// WHERE 比较 RHS (相关条件). decorrelate_pred 改写为非关联 IN 后消失;
    /// 泄漏到执行层是 bug (sql_to_col 防御报错). 同 “执行前必解”占位家族.
    ColRef(String),
    /// ⭐ PG 兼容 (UPDATE SET 表达式): `SET c = <expr>` — 二值算术/一元 NOT/
    /// 列自引用. 仅在 UPDATE SET RHS 出现; worker 读旧行后对旧值求值.
    Expr(Box<ScalarExpr>),
    /// ⭐ PG 兼容 (UPDATE SET `= NOW()`): 当前时间戳字面量. 求值时展开为
    /// 当前 Unix 微秒 (时间列) 或 ISO 字符串 (其他列), 由 sql_to_col 转换.
    Now,
}

/// ⭐ F73: IN 集合原地排序去重 (同型集合: 全 Int 按值 / 全 Str 按字节序).
/// 大集合求值走二分依赖有序; 混型 (含 Float / 跨型) 保持原序不动 (求值回退线性).
/// 成员语义不变 (集合无序), 仅重排 + 去重.
pub fn sort_in_set(set: &mut Vec<SqlValue>) {
    let all_int = set.iter().all(|v| matches!(v, SqlValue::Int(_)));
    let all_str = set.iter().all(|v| matches!(v, SqlValue::Str(_)));
    if all_int {
        set.sort_by_key(|v| match v {
            SqlValue::Int(i) => *i,
            _ => unreachable!(),
        });
        set.dedup();
    } else if all_str {
        set.sort_by(|a, b| match (a, b) {
            (SqlValue::Str(x), SqlValue::Str(y)) => x.cmp(y),
            _ => unreachable!(),
        });
        set.dedup();
    }
}

/// 比较算子 (WHERE 条件).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CmpOp {
    Eq,
    Gt,
    Ge,
    Lt,
    Le,
    /// ⭐ S2: 不等 (纯残余过滤, 不产界).
    Ne,
    /// ⭐ S2: IN 集合 (值在 Cond::set; 索引列可提 [min,max] 界 + 残余精确).
    In,
    /// ⭐ compat: JSONB 存在操作符 `j ? 'key'` (列含 JSON 顶层键; 纯残余过滤, 不下推).
    JsonExists,
}
