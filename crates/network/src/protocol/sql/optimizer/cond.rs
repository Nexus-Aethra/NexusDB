// Cond 完整归一与 NOT 叶反转.
use super::super::ast::{Cond, Pred};
use super::negate::negate_cond;
use super::normalize::normalize_pred;
use super::or_in::or_eq_to_in;

/// ⭐ 对 `Pred<Cond>` 做完整归一 (含叶子反转): NOT 叶子 → 反转算子.
/// 供 worker 物理规划在索引选择前调用。
pub fn normalize_pred_cond(pred: &Pred<Cond>) -> (Pred<Cond>, bool) {
    // 第一遍: 结构归一
    let (np, is_false) = normalize_pred(pred);
    if is_false {
        return (np, true);
    }
    // 第二遍: 处理 NOT 直接作用叶子 (结构归一后 NOT 只可能直接包叶子)
    let np2 = push_not_to_leaf(&np);
    // 第三遍: 再归一 (展开单元素/恒真恒假)
    let (np3, is_false2) = normalize_pred(&np2);
    if is_false2 {
        return (np3, true);
    }
    // ⭐ M2c: 同列等值 OR → IN 合并 (含 OR 的 AND 谓词可重新进入下推路径)
    let np4 = or_eq_to_in(&np3);
    // 第四遍: In 叶子可能改变上层 And/Or 结构, 再归一一次 (幂等)
    normalize_pred(&np4)
}

/// 递归把 `NOT(Leaf)` 反转, `NOT(复合)` 已由归一处理.
fn push_not_to_leaf(pred: &Pred<Cond>) -> Pred<Cond> {
    match pred {
        Pred::Not(inner) => match inner.as_ref() {
            Pred::Leaf(c) => match negate_cond(c) {
                Some(nc) => Pred::Leaf(nc),
                None => pred.clone(),
            },
            Pred::And(v) => Pred::And(v.iter().map(push_not_to_leaf).collect()),
            Pred::Or(v) => Pred::Or(v.iter().map(push_not_to_leaf).collect()),
            Pred::Not(b) => push_not_to_leaf(b),
        },
        Pred::And(v) => Pred::And(v.iter().map(push_not_to_leaf).collect()),
        Pred::Or(v) => Pred::Or(v.iter().map(push_not_to_leaf).collect()),
        Pred::Leaf(_) => pred.clone(),
    }
}
