// 谓词树结构归一与恒真/恒假/析取判断.
use super::super::ast::Pred;

/// 归一化谓词树 — 展开单元素集合 / 消 NOT NOT / 德摩根 / 恒真恒假标记.
/// 返回 (归一后的谓词, 是否恒假).
///
/// 注意: NOT 直接作用于叶子的情况**不在此反转** (泛型 C 无法构造反转叶子),
/// 由具体类型的 `negate_cond` (worker 层) 在需要时调用。
pub fn normalize_pred<C>(pred: &Pred<C>) -> (Pred<C>, bool)
where
    C: Clone + PartialEq,
{
    match pred {
        // 恒假: 空 OR
        Pred::Or(v) if v.is_empty() => (Pred::Or(vec![]), true),
        // 恒真: 空 AND
        Pred::And(v) if v.is_empty() => (Pred::And(vec![]), false),
        Pred::Leaf(c) => (Pred::Leaf(c.clone()), false),
        Pred::And(v) => {
            let mut children = Vec::with_capacity(v.len());
            let mut is_false = false;
            for p in v {
                let (np, nf) = normalize_pred(p);
                if nf {
                    is_false = true; // AND 中一项恒假 → 整体恒假
                    continue;
                }
                children.push(np);
            }
            if is_false {
                (Pred::And(children), true)
            } else if children.len() == 1 {
                (children.pop().unwrap(), false)
            } else {
                (Pred::And(children), false)
            }
        }
        Pred::Or(v) => {
            let mut children = Vec::with_capacity(v.len());
            let mut is_true = false;
            for p in v {
                let (np, nf) = normalize_pred(p);
                if !nf && is_always_true(&np) {
                    is_true = true;
                }
                children.push(np);
            }
            if is_true {
                // OR 含恒真项 → 整体恒真; 返回结构 (调用方短路)
                (Pred::Or(children), false)
            } else if children.len() == 1 {
                (children.pop().unwrap(), false)
            } else {
                (Pred::Or(children), false)
            }
        }
        Pred::Not(inner) => {
            // NOT NOT x → x
            if let Pred::Not(inner2) = inner.as_ref() {
                return normalize_pred(inner2);
            }
            // 德摩根下推
            match inner.as_ref() {
                Pred::And(v) => {
                    // NOT (A AND B) → (NOT A) OR (NOT B)
                    let parts: Vec<Pred<C>> = v
                        .iter()
                        .map(|p| normalize_pred(&Pred::Not(Box::new(p.clone()))).0)
                        .collect();
                    let or = Pred::Or(parts);
                    normalize_pred(&or)
                }
                Pred::Or(v) => {
                    // NOT (A OR B) → (NOT A) AND (NOT B)
                    let parts: Vec<Pred<C>> = v
                        .iter()
                        .map(|p| normalize_pred(&Pred::Not(Box::new(p.clone()))).0)
                        .collect();
                    let and = Pred::And(parts);
                    normalize_pred(&and)
                }
                // NOT 直接作用于叶子 — 泛型下无法反转, 保守保留 (语义不变)
                Pred::Leaf(_) | Pred::Not(_) => (Pred::Not(inner.clone()), false),
            }
        }
    }
}

/// 谓词是否恒真 (空 AND).
pub fn is_always_true<C>(pred: &Pred<C>) -> bool {
    matches!(pred, Pred::And(v) if v.is_empty())
}

/// 谓词是否恒假 (空 OR).
pub fn is_always_false<C>(pred: &Pred<C>) -> bool {
    matches!(pred, Pred::Or(v) if v.is_empty())
}

/// 取析取 (OR) 的叶分支集合. 仅当顶层是 OR 且每个分支都是单叶子时返回 Some,
/// 否则 None. ⭐ M2: 供 OR → 索引并集展开.
pub fn as_disjuncts<C>(pred: &Pred<C>) -> Option<Vec<&C>>
where
    C: Clone,
{
    let Pred::Or(branches) = pred else {
        return None;
    };
    let mut out = Vec::with_capacity(branches.len());
    for b in branches {
        match b {
            Pred::Leaf(c) => out.push(c),
            // 含 AND/NOT/嵌套 OR 的分支无法单一区间 → 保守不展开
            _ => return None,
        }
    }
    Some(out)
}
