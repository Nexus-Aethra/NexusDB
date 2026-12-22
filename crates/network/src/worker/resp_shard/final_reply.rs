// RESP shard 回包默认结果渲染。
use super::super::*;
use super::vector_reply::*;

pub(super) fn render(conn: &mut ConnState, seq: u64, result: &BatchResult) -> Vec<u8> {
    let codec = RespCodec::new();
    match result {
        // ⭐ 事务 v1: TxnApplied 只出现在 SQL 门面 (上方 sql_txn_agg 已拦截)
        BatchResult::TxnApplied(_) => codec.encode_error("unexpected txn reply"),
        // ⭐ M3-2: 行数估计只出现在 worker 内部 (JOIN 驱动选择), 门面拦截
        BatchResult::RowCount(_) => codec.encode_error("unexpected rowcount reply"),
        // ⭐ 推理地基 P1: 代际查询只出现在 ShardManager 内部 (集群快照), 门面拦截
        BatchResult::CommitEpochValue(_) => codec.encode_error("unexpected epoch reply"),
        // ⭐ M3-4: distinct 估计只出现在 worker 内部 (JOIN 索引选择)
        BatchResult::DistinctCounts(_) => codec.encode_error("unexpected distinct reply"),
        // ⭐ M3-5: min/max 估计只出现在 worker 内部 (JOIN 范围选择)
        BatchResult::RangeBounds(_) => codec.encode_error("unexpected range reply"),
        // ⭐ Phase Scan: 列表扫描只暴露给嵌入式 API, 不走 RESP 门面
        BatchResult::Keys(_) | BatchResult::KeysWithValues(_) => {
            codec.encode_error("scan keys not supported on RESP facade")
        }
        // ⭐ F65: 占坑结果只出现在 SQL 门面 (sql_unique_drive 已拦截)
        BatchResult::ReserveOk | BatchResult::ReserveConflict { .. } => {
            codec.encode_error("unexpected unique reply")
        }
        BatchResult::Catalog(_) => codec.encode_error("unexpected catalog reply"),
        BatchResult::ProjRows(_) => codec.encode_error("unexpected join reply"),
        BatchResult::PutOk | BatchResult::MultiPutOk | BatchResult::PutVecOk(_) => {
            codec.encode_ok()
        }
        BatchResult::GetVecValue(None) => codec.encode_nil(),
        BatchResult::GetVecValue(Some(payload)) => encode_getvec(&codec, payload),
        BatchResult::VecSearchResults(candidates) => encode_vecsearch_results(&codec, candidates),
        BatchResult::Stale {
            start_epoch,
            end_epoch,
        } => codec.encode_error(&format!(
            "ERR_STALE_VECTOR_SEARCH: start={start_epoch} end={end_epoch}"
        )),
        BatchResult::GetValue(None) => codec.encode_nil(),
        BatchResult::GetValue(Some(stored)) => match try_render(stored) {
            // ⭐ N3: 按 tag 渲染 (RAW 借用零拷贝; 数值二进制 → 字符串)
            Ok(value) => codec.encode_bulk(&value),
            Err(e) => codec.encode_error(e),
        },
        BatchResult::DeleteExisted(existed) => codec.encode_integer(*existed as i64),
        BatchResult::Integer(n) => codec.encode_integer(*n),
        // INCRBYFLOAT: Redis 语义回 bulk string (非 integer)
        BatchResult::Double(f) => codec.encode_bulk(format!("{f}").as_bytes()),
        // ⭐ Phase H: HMGET 单 op 直回 Values → *N 数组 (逐项渲染;
        // ⭐ C1: ZMSCORE 的 Values 已成形, 裸 bulk 直出)
        BatchResult::Values(vs) => {
            let raw = conn.values_raw.remove(&seq);
            let mut out = format!("*{}\r\n", vs.len()).into_bytes();
            let mut render_error = None;
            for v in vs {
                match v {
                    Some(stored) => {
                        if raw {
                            out.extend_from_slice(&codec.encode_bulk(stored));
                        } else {
                            match try_render(stored) {
                                Ok(value) => out.extend_from_slice(&codec.encode_bulk(&value)),
                                Err(e) => {
                                    render_error = Some(e);
                                    break;
                                }
                            }
                        }
                    }
                    None => out.extend_from_slice(b"$-1\r\n"),
                }
            }
            match render_error {
                Some(e) => codec.encode_error(e),
                None => out,
            }
        }
        // ⭐ Phase H: HGETALL/HKEYS/HVALS/HSCAN 按 pairs_kind 渲染
        BatchResult::Pairs(ps) => {
            let kind = conn.pairs_kind.remove(&seq).unwrap_or(PairsKind::All);
            encode_pairs(&codec, ps, kind)
        }
        // ⭐ Phase Set: SMEMBERS/SSCAN/SPOP/SRANDMEMBER 按 members_kind 渲染
        BatchResult::Members(ms) => {
            let kind = conn.members_kind.remove(&seq).unwrap_or(MembersKind::List);
            match kind {
                MembersKind::List => {
                    let mut out = format!("*{}\r\n", ms.len()).into_bytes();
                    for m in ms {
                        out.extend_from_slice(&codec.encode_bulk(m));
                    }
                    out
                }
                MembersKind::Scan => {
                    let mut out = b"*2\r\n".to_vec();
                    out.extend_from_slice(&codec.encode_bulk(b"0"));
                    out.extend_from_slice(&format!("*{}\r\n", ms.len()).into_bytes());
                    for m in ms {
                        out.extend_from_slice(&codec.encode_bulk(m));
                    }
                    out
                }
                MembersKind::One => match ms.first() {
                    Some(m) => codec.encode_bulk(m),
                    None => codec.encode_nil(),
                },
            }
        }
        // ⭐ Phase Z: ZSCORE/ZRANK 可选成员 (Some→bulk, None→nil)
        BatchResult::OptMember(m) => match m {
            Some(b) => codec.encode_bulk(b),
            None => codec.encode_nil(),
        },
        // ⭐ C1: SMISMEMBER → *N 个 :0/:1
        BatchResult::IntList(ns) => {
            let mut out = format!("*{}\r\n", ns.len()).into_bytes();
            for n in ns {
                out.extend_from_slice(&codec.encode_integer(*n));
            }
            out
        }
        // ⭐ Q5: Rows 是 SQL 门面专属 (RESP 命令不产生; 防御性兜底)
        BatchResult::Rows(_) => codec.encode_error("row results unsupported on RESP"),
        BatchResult::SegmentStats(_) => codec.encode_error("segment stats unsupported on RESP"),
        BatchResult::Error(e) => codec.encode_error(e),
    }
}
