use super::primitives::*;

/// ⭐ U1: 统一 per-key 类型 meta 行的物理 key 首字节 (与 kind 无关).
/// 与 S/H/L/T/Z 均不冲突; 保证一个 key 至多一行类型 meta.
pub const TYPE_META: u8 = b'#';

/// ⭐ U1: 统一类型 meta 行: `[#][klen][key]` (每 key 唯一, 与 kind 无关).
/// value = `[kind_byte][count u64 LE]` (List 额外 `[head i64][tail i64]`).
/// 类型检查只需 1 次探测即知 key 是哪种复合类型.
pub fn encode_type_meta(key: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(1 + 2 + key.len());
    out.push(TYPE_META);
    push_varint(&mut out, key.len() as u32);
    out.extend_from_slice(key);
    out
}

/// 全部类型 meta 行的扫描前缀 (recover 计数重建用; 仅 `[#]` 行).
pub fn type_meta_scan_prefix() -> Vec<u8> {
    vec![TYPE_META]
}

/// 解析 `[#][klen][key]` → user key.
pub fn split_type_meta(encoded: &[u8]) -> Option<&[u8]> {
    if encoded.first() != Some(&TYPE_META) {
        return None;
    }
    let rest = &encoded[1..];
    let (klen, n) = read_varint(rest)?;
    let klen = klen as usize;
    let body = &rest[n..];
    if body.len() < klen {
        return None;
    }
    Some(&body[..klen])
}

/// ⭐ Q1 (SQL 索引): 表级 schema 保留行首字节 (与 S/H/L/T/Z/#/I 均不冲突).
/// 每表至多一行, 无 user key 段 — 整个物理 key 就是 `[$]` 单字节.
pub const SCHEMA_ROW: u8 = b'$';

/// schema 行物理 key: `[$]` (表级单行).
pub fn encode_schema_row() -> Vec<u8> {
    vec![SCHEMA_ROW]
}

/// 复合结构 data 行前缀: `[kind][1][klen][key]` (范围扫描的精确前缀).
pub fn data_prefix(kind: u8, key: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(2 + 2 + key.len());
    out.push(kind);
    out.push(SUB_DATA);
    push_varint(&mut out, key.len() as u32);
    out.extend_from_slice(key);
    out
}

/// 复合结构 data 行: `[kind][1][klen][key][suffix]`
/// (suffix = hash field / set member / list idx / zset member).
pub fn encode_data(kind: u8, key: &[u8], suffix: &[u8]) -> Vec<u8> {
    let mut out = data_prefix(kind, key);
    out.extend_from_slice(suffix);
    out
}

/// 解析 data 行 (含 meta 行), 返回 (user_key, suffix).
/// meta 行的 suffix 为空. 用于范围扫描输出剥前缀 (HKEYS/SMEMBERS...).
pub fn split_data(encoded: &[u8]) -> Option<(&[u8], &[u8])> {
    if encoded.len() < 2 {
        return None;
    }
    let rest = &encoded[2..];
    let (klen, n) = read_varint(rest)?;
    let klen = klen as usize;
    let body = &rest[n..];
    if body.len() < klen {
        return None;
    }
    Some((&body[..klen], &body[klen..]))
}

// =====================================================================
// ZSet score 索引: [Z][2][klen][key][score 8B 保序][member]
// =====================================================================

/// ZSet score 索引行: `[Z][2][klen][key][score8][member]`.
pub fn encode_zscore(key: &[u8], score: [u8; 8], member: &[u8]) -> Vec<u8> {
    let mut out = zscore_prefix(key);
    out.extend_from_slice(&score);
    out.extend_from_slice(member);
    out
}

/// ZSet score 索引前缀 `[Z][2][klen][key]` (整个 zset 的 score 有序扫描).
pub fn zscore_prefix(key: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(2 + 2 + key.len() + 8);
    out.push(KIND_ZSET);
    out.push(SUB_ZSCORE);
    push_varint(&mut out, key.len() as u32);
    out.extend_from_slice(key);
    out
}

/// 解析 score 索引行, 返回 (user_key, score8, member).
pub fn split_zscore(encoded: &[u8]) -> Option<(&[u8], [u8; 8], &[u8])> {
    if encoded.len() < 2 {
        return None;
    }
    let rest = &encoded[2..];
    let (klen, n) = read_varint(rest)?;
    let klen = klen as usize;
    let body = &rest[n..];
    if body.len() < klen + 8 {
        return None;
    }
    let key = &body[..klen];
    let score: [u8; 8] = body[klen..klen + 8].try_into().ok()?;
    let member = &body[klen + 8..];
    Some((key, score, member))
}
