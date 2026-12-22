use crate::keyspace as ks;
use crate::registry::RegistryError;
use crate::row::{self, ColValue};
use crate::schema::{ColType, TableSchema};

/// schema/row 错误统一挂到 RegistryError::Schema.
pub(super) fn se(e: impl std::fmt::Display) -> RegistryError {
    RegistryError::Schema(e.to_string())
}

/// 索引扫描条目: (索引原值, pk, row_bytes; 覆盖索引时 row 为空).
pub type IndexEntry = (Vec<u8>, Vec<u8>, Vec<u8>);

/// ⭐ F67 (JOIN): 下推谓词算子 (与 network CmpOp 一一对应; 定于 storage 避分层反向).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PredOp {
    Eq,
    Ne,
    Gt,
    Ge,
    Lt,
    Le,
    In,
}

/// ⭐ F67 (JOIN): 下推到 shard 本地执行的谓词 `列号 op 值` (AND 连接).
/// In 时 val 忽略、用 set; 其余用 val、set 空. 列号由 worker 按各表 schema 解析.
#[derive(Debug, Clone)]
pub struct ScanPred {
    pub col: u16,
    pub op: PredOp,
    pub val: ColValue,
    pub set: Vec<ColValue>,
}

/// ⭐ F68 (JOIN): 索引驱动 gather 提示 — 先走索引范围扫缩候选, 再残余 preds 精确.
/// lo/hi 为闭区间界 (None = 无界); worker 只作过度近似到界, 正确性由 preds 保证.
#[derive(Debug, Clone)]
pub struct IndexHint {
    pub iid: u32,
    pub lo: Option<ColValue>,
    pub hi: Option<ColValue>,
    /// ⭐ PG 兼容 (范围查): 扫主键 B+Tree 区间 (非二级索引). 主键列范围谓词
    /// (BETWEEN/>=/<=) 用此走主键索引, 避免全表扫.
    pub pk: bool,
}

/// ⭐ F70 (JOIN): 键集合索引点查提示 — probe 侧只回 join 键 ∈ keys 的行.
/// 前序已 gather 表的 ON 等值键值集合; shard 端对每键等值索引点查 (bloom 短路).
#[derive(Debug, Clone)]
pub struct KeySetHint {
    pub iid: u32,
    pub keys: Vec<ColValue>,
}

/// ⭐ F67 (JOIN): ColValue 跨型比较 (语义与 worker sql_cmp 一致: 数值跨 I64/F64,
/// Bytes 字典序, 数值列对 Bytes 按解析; NULL → None 不匹配). a=列值, b=谓词值.
fn cmp_colval(a: &ColValue, b: &ColValue) -> Option<std::cmp::Ordering> {
    use ColValue::*;
    match (a, b) {
        (Null, _) | (_, Null) => None,
        (I64(x), I64(y)) => Some(x.cmp(y)),
        (I64(x), F64(y)) => (*x as f64).partial_cmp(y),
        (F64(x), I64(y)) => x.partial_cmp(&(*y as f64)),
        (F64(x), F64(y)) => x.partial_cmp(y),
        (Bytes(x), Bytes(y)) => Some(x.as_slice().cmp(y.as_slice())),
        (I64(x), Bytes(s)) => {
            let t = std::str::from_utf8(s).ok()?.trim();
            if let Ok(y) = t.parse::<i64>() {
                Some(x.cmp(&y))
            } else {
                (*x as f64).partial_cmp(&t.parse::<f64>().ok()?)
            }
        }
        (F64(x), Bytes(s)) => {
            x.partial_cmp(&std::str::from_utf8(s).ok()?.trim().parse::<f64>().ok()?)
        }
        _ => None,
    }
}

/// ⭐ F67 (JOIN): 单行过谓词集 (AND; NULL 列恒 false, 与 sql_eval_conds 同义).
pub(super) fn row_pass_preds(cols: &[ColValue], preds: &[ScanPred]) -> bool {
    use std::cmp::Ordering;
    for p in preds {
        let Some(cv) = cols.get(p.col as usize) else {
            return false;
        };
        if p.op == PredOp::In {
            if !p
                .set
                .iter()
                .any(|v| cmp_colval(cv, v) == Some(Ordering::Equal))
            {
                return false;
            }
            continue;
        }
        let pass = match cmp_colval(cv, &p.val) {
            None => false,
            Some(o) => match p.op {
                PredOp::Eq => o == Ordering::Equal,
                PredOp::Ne => o != Ordering::Equal,
                PredOp::Gt => o == Ordering::Greater,
                PredOp::Ge => o != Ordering::Less,
                PredOp::Lt => o == Ordering::Less,
                PredOp::Le => o != Ordering::Greater,
                PredOp::In => unreachable!(),
            },
        };
        if !pass {
            return false;
        }
    }
    true
}

/// 单索引的 (iid, 编码值 | None-NULL) 快照 (update/delete 时对比新旧).
pub(super) type IndexValSnapshot = Vec<(u32, Option<Vec<u8>>)>;

/// 按列类型编码索引值段 (含型别字节). NULL → None (不入索引).
/// 类型不符在 encode_row 已拦, 此处防御性返回 None.
/// (pub: worker 路由缓存与引擎共用同一编码, 保证 bloom 键一致)
pub fn index_val_bytes(ty: ColType, v: &ColValue) -> Option<Vec<u8>> {
    match (ty, v) {
        (_, ColValue::Null) => None,
        (ColType::I64, ColValue::I64(x)) => Some(ks::encode_index_num(ks::encode_idx(*x))),
        (ColType::F64, ColValue::F64(x)) => Some(ks::encode_index_num(ks::encode_f64_ordered(*x))),
        // ⭐ F80: Bool/Date/Time/Timestamp 以 i64 承载 → 复用保序数值索引
        (ColType::Bool | ColType::Date | ColType::Time | ColType::Timestamp, ColValue::I64(x)) => {
            Some(ks::encode_index_num(ks::encode_idx(*x)))
        }
        (ColType::Str | ColType::Bytes | ColType::Json | ColType::Uuid, ColValue::Bytes(b)) => {
            Some(ks::encode_index_bytes(b))
        }
        // ⭐ F81: Decimal → 17B 保序索引值
        (ColType::Decimal { .. }, ColValue::Decimal(x, _)) => {
            Some(ks::encode_index_decimal(ks::encode_i128_ordered(*x)))
        }
        _ => None,
    }
}

/// ⭐ PG 兼容 (FMT_VER 7): 索引 key 编码 — 多列索引拼接各列编码
/// (长度前缀防碰撞: `[u16 len][enc]...`). 单列索引保持 `index_val_bytes`
/// 原编码 (兼容存量索引行/bloom 键). 任一列为 NULL → None (不入索引).
pub fn index_vals_bytes(
    schema: &TableSchema,
    idx: &crate::schema::IndexDef,
    values: &[ColValue],
) -> Option<Vec<u8>> {
    if idx.cols.len() == 1 {
        let c = idx.cols[0] as usize;
        return index_val_bytes(schema.columns[c].ty, &values[c]);
    }
    // ⭐ 复合 key: `[IVAL_COMPOSITE][nseg][u16 len][enc]...` — 型别字节让
    // split_index_val 正确切分 (长度前缀防碰撞, 型别字节防误判单值).
    let mut out = Vec::with_capacity(16);
    out.push(crate::keyspace::IVAL_COMPOSITE);
    out.push(idx.cols.len() as u8);
    for &c in &idx.cols {
        let enc = index_val_bytes(schema.columns[c as usize].ty, &values[c as usize])?;
        out.extend_from_slice(&(enc.len() as u16).to_le_bytes());
        out.extend_from_slice(&enc);
    }
    Some(out)
}

/// `row_incr` 的精确增量类型；保留 HINCRBY 的 i64 溢出语义。
#[derive(Debug, Clone, Copy)]
pub enum RowIncrDelta {
    Int(i64),
    Float(f64),
}

/// 从存量 row 字节算全部索引值: `[(iid, Some(enc_val) | None-NULL)]`.
pub(super) fn index_vals_of(
    schema: &TableSchema,
    row_bytes: &[u8],
) -> Result<IndexValSnapshot, RegistryError> {
    schema
        .indexes
        .iter()
        .map(|idx| {
            // ⭐ PG 兼容 (FMT_VER 7): 复合索引 → 拼接各列编码 (长度前缀)
            if idx.cols.len() == 1 {
                let c = idx.cols[0];
                let v = row::read_col(schema, row_bytes, c).map_err(se)?;
                return Ok((idx.iid, index_val_bytes(schema.columns[c as usize].ty, &v)));
            }
            let mut out = Vec::with_capacity(16);
            out.push(crate::keyspace::IVAL_COMPOSITE);
            out.push(idx.cols.len() as u8);
            let mut any_null = false;
            for &c in &idx.cols {
                let v = row::read_col(schema, row_bytes, c).map_err(se)?;
                let Some(e) = index_val_bytes(schema.columns[c as usize].ty, &v) else {
                    any_null = true;
                    break;
                };
                out.extend_from_slice(&(e.len() as u16).to_le_bytes());
                out.extend_from_slice(&e);
            }
            Ok((idx.iid, if any_null { None } else { Some(out) }))
        })
        .collect()
}
