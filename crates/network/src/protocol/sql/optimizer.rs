//! ⭐ 逻辑优化 (RBO) — 纯 AST 变换, 不改变 SQL 语义.
//!
//! 安全规则集 (P0):
//! - 结构归一: `And([x]) → x` / `Or([x]) → x` / 空 And = 恒真 / 空 Or = 恒假
//! - NOT 化简: `NOT NOT x` → `x`; 德摩根: `NOT (A AND B)` → `(NOT A) OR (NOT B)`
//! - 叶子反转: `negate_cond` — `NOT (a = 1)` → `a <> 1` (等值/范围算子)
//! - 恒真/恒假短路: 恒假谓词可直接返回空结果
//!
//! 原则: 所有规则确定性、幂等 (对结果再应用不改变); 便于与执行结果一致性对比。

mod cond;
mod negate;
mod normalize;
mod or_in;
#[cfg(test)]
mod tests;

pub use cond::normalize_pred_cond;
pub use negate::{OrEqInLeaf, negate_cond};
pub use normalize::{as_disjuncts, is_always_false, is_always_true, normalize_pred};
pub use or_in::or_eq_to_in;
