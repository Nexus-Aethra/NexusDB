// 叶子反转与 OR→IN 叶子访问 trait.
use super::super::ast::{CmpOp, Cond, JoinCond, SqlValue};

/// 反转单个叶子条件 (等值/范围算子) — `NOT (a = 1)` → `a <> 1` 等.
/// 对 IN / LIKE 等无法确定补集的算子返回 None (保守保留).
pub fn negate_cond(cond: &Cond) -> Option<Cond> {
    let op = match cond.op {
        CmpOp::Eq => CmpOp::Ne,
        CmpOp::Ne => CmpOp::Eq,
        CmpOp::Gt => CmpOp::Le,
        CmpOp::Ge => CmpOp::Lt,
        CmpOp::Lt => CmpOp::Ge,
        CmpOp::Le => CmpOp::Gt,
        _ => return None,
    };
    Some(Cond {
        col: cond.col.clone(),
        op,
        val: cond.val.clone(),
        set: vec![],
        is_null_check: cond.is_null_check,
    })
}

/// 叶子类型的最小协议 — 泛型 OR→IN 合并所需访问器.
pub trait OrEqInLeaf {
    fn op(&self) -> CmpOp;
    fn val(&self) -> &SqlValue;
    fn set(&self) -> &Vec<SqlValue>;
    fn is_null_check(&self) -> bool;
    fn col_key(&self) -> String;
    fn build_in(col: &Self, set: Vec<SqlValue>) -> Self;
}

impl OrEqInLeaf for Cond {
    fn op(&self) -> CmpOp {
        self.op
    }
    fn val(&self) -> &SqlValue {
        &self.val
    }
    fn set(&self) -> &Vec<SqlValue> {
        &self.set
    }
    fn is_null_check(&self) -> bool {
        self.is_null_check
    }
    fn col_key(&self) -> String {
        self.col.clone()
    }
    fn build_in(col: &Self, set: Vec<SqlValue>) -> Self {
        Cond {
            col: col.col.clone(),
            op: CmpOp::In,
            val: SqlValue::Null,
            set,
            is_null_check: false,
        }
    }
}

impl OrEqInLeaf for JoinCond {
    fn op(&self) -> CmpOp {
        self.op
    }
    fn val(&self) -> &SqlValue {
        &self.val
    }
    fn set(&self) -> &Vec<SqlValue> {
        &self.set
    }
    fn is_null_check(&self) -> bool {
        self.is_null_check
    }
    fn col_key(&self) -> String {
        match &self.col.qualifier {
            Some(qualifier) => format!("{qualifier}.{}", self.col.col),
            None => self.col.col.clone(),
        }
    }
    fn build_in(col: &Self, set: Vec<SqlValue>) -> Self {
        JoinCond {
            col: col.col.clone(),
            op: CmpOp::In,
            val: SqlValue::Null,
            set,
            is_null_check: false,
        }
    }
}
