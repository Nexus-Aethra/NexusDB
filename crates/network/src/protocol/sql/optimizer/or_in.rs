// 同列等值 OR → IN 合并.
use super::super::ast::{CmpOp, Pred, SqlValue, sort_in_set};
use super::negate::OrEqInLeaf;

/// ⭐ M2c: 同列等值 OR → IN 合并.
///
/// `a=1 OR a=2 OR a=3` → `a IN (1,2,3)` (sort_in_set 排序去重).
/// 让含 OR 的 AND 谓词 (如 `(a=1 OR a=2) AND b>15`) 重新进入 AND 下推路径:
/// 单表 `sql_plan_select` 的索引计分 / JOIN `ScanFiltered` 广播均可利用.
/// 保守: 仅当 OR 全分支为同列 Eq 叶子; 混合算子/跨列/嵌套 → 原样保留 (语义不变).
pub fn or_eq_to_in<C>(pred: &Pred<C>) -> Pred<C>
where
    C: OrEqInLeaf + Clone,
{
    match pred {
        Pred::Or(v) => {
            let mut col: Option<String> = None;
            let mut vals: Vec<SqlValue> = Vec::with_capacity(v.len());
            let mut ok = true;
            for b in v {
                match b {
                    Pred::Leaf(c)
                        if c.op() == CmpOp::Eq && c.set().is_empty() && !c.is_null_check() =>
                    {
                        let key = c.col_key();
                        match col {
                            None => col = Some(key),
                            Some(ex) if ex != key => {
                                ok = false;
                                break;
                            }
                            _ => {}
                        }
                    }
                    _ => {
                        ok = false;
                        break;
                    }
                }
                if ok && let Pred::Leaf(c) = b {
                    vals.push(c.val().clone());
                }
            }
            // OR 单分支已被结构归一展开为 Leaf, 到这里必然 ≥2 分支 (且全 Eq 同列)
            if ok
                && let Some(c0) = v.iter().find_map(|b| match b {
                    Pred::Leaf(c) => Some(c),
                    _ => None,
                })
            {
                let mut set = vals;
                sort_in_set(&mut set);
                return Pred::Leaf(C::build_in(c0, set));
            }
            pred.clone()
        }
        Pred::And(v) => Pred::And(v.iter().map(or_eq_to_in).collect()),
        Pred::Not(b) => Pred::Not(Box::new(or_eq_to_in(b))),
        Pred::Leaf(_) => pred.clone(),
    }
}
