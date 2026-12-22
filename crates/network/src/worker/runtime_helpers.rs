// worker 事务/路由/盐值辅助（从 worker/mod.rs 拆出）。
use super::*;

// =====================================================================
// ⭐ X3 (SQL 落地): 规划 / 执行 / 过滤 / 渲染
// =====================================================================

/// ⭐ W2/事务 v1: RowPut 喂进程级路由 bloom (value → shard).
/// 事务缓冲时也喂 — rollback 后只多假阳性 (只增语义无害);
/// commit 时不重复喂.
pub(crate) fn feed_route_bloom(
    conn: &ConnState,
    db: &str,
    table: &str,
    schema: &TableSchema,
    op: &BatchOp,
    sid: usize,
) {
    let sh = &conn.sql_shared;
    let ckey = (db.to_string(), table.to_string());
    if !rlock(&sh.created_here).contains(&ckey) {
        return;
    }
    let (BatchOp::RowPut { values, .. } | BatchOp::RowInsert { values, .. }) = op else {
        return;
    };
    for idx in schema.indexes.iter() {
        if let Some(enc) = storage::sql_rows::index_vals_bytes(schema, idx, values) {
            let entry = rlock(&sh.routes)
                .get(&(ckey.0.clone(), ckey.1.clone(), idx.iid))
                .cloned();
            if let Some(blooms) = entry {
                blooms[sid].insert(&enc);
            }
        }
    }
}

/// ⭐ 路由 bloom 失效 (UPDATE/upsert 可能引入未喂入 bloom 的新索引值).
///
/// 只增 bloom 对 INSERT 安全 (每次新值都 feed)，但 UPDATE 换值是
/// "删旧索引行 + 写新索引行"，worker 侧未喂新值 → 等值查询会零任务短路
/// 丢结果 (假阴性)。失效该表的进程级路由条目后回退广播，shard 本地
/// bloom/索引仍保证正确性；trade-off 是更新过的表不再享受 worker 路由剪枝。
pub(crate) fn invalidate_route_blooms(conn: &ConnState, db: &str, table: &str) {
    let sh = &conn.sql_shared;
    let ckey = (db.to_string(), table.to_string());
    if !rlock(&sh.created_here).contains(&ckey) {
        return;
    }
    let mut routes = wlock(&sh.routes);
    routes.retain(|(d, t, _), _| !(d == db && t == table));
}

/// ⭐ 事务 RYOW (F63 正确性): 重放事务内同一 pk 的全部缓冲 op,
/// 得出该 pk 的未提交最终态. 返回:
/// - `Resolved(Some(values))`: 纯内存可定 (首 op 是 RowPut 或 Delete)
/// - `Resolved(None)`: 最终被删
/// - `NeedBase(sets)`: 首 op 是基于已提交行的 UPDATE, 需读盘基行再叠加 sets
pub(crate) enum RyowState {
    Resolved(Option<Vec<ColValue>>),
    NeedBase(Vec<(u16, storage::row::SetVal)>),
}

pub(crate) fn resolve_ryow(txn: &TxnState, tkey: &(String, String, Vec<u8>)) -> Option<RyowState> {
    // 收集该 pk 的全部缓冲 op (保序)
    let ops: Vec<&BatchOp> = txn
        .ops
        .iter()
        .filter(|op| {
            let (d, t, k) = op.locator();
            d == tkey.0 && t == tkey.1 && k.as_ref() == tkey.2.as_slice()
        })
        .collect();
    if ops.is_empty() {
        return None;
    }
    let mut cur: Option<Vec<ColValue>> = None; // 纯内存态
    let mut pending_sets: Vec<(u16, storage::row::SetVal)> = Vec::new(); // 基于盘行的叠加
    let mut based_on_disk = false;
    for op in ops {
        match op {
            BatchOp::RowPut { values, .. } | BatchOp::RowInsert { values, .. } => {
                cur = Some(values.clone());
                pending_sets.clear();
                based_on_disk = false;
            }
            BatchOp::RowDelete { .. } => {
                // 删后态确定 — 后续同 pk op 只可能是再 INSERT (RowPut 覆盖),
                // 由循环继续处理; 此处仅重置
                cur = None;
                pending_sets.clear();
                based_on_disk = false;
            }
            BatchOp::RowUpdate { sets, .. } => {
                // ⭐ PG 兼容: SET 值或表达式; 事务缓冲 v1 仅支持值 (表达式需
                // 旧行求值, 事务内退化为不支持 — 由 worker 在非事务路径处理).
                if let Some(v) = cur.as_mut() {
                    for (ci, sv) in sets {
                        let Some(slot) = v.get_mut(*ci as usize) else {
                            continue;
                        };
                        if let storage::row::SetVal::Val(cv) = sv {
                            *slot = cv.clone();
                        }
                        // Expr 在事务纯内存态无法求值 → 保持旧值 (v1 边界)
                    }
                } else {
                    // 基于已提交盘行: 累积 sets (后写覆盖前写); 表达式保留待 shard
                    based_on_disk = true;
                    for (ci, sv) in sets {
                        if let Some(e) = pending_sets.iter_mut().find(|(c, _)| c == ci) {
                            e.1 = sv.clone();
                        } else {
                            pending_sets.push((*ci, sv.clone()));
                        }
                    }
                }
            }
            _ => {}
        }
    }
    if based_on_disk {
        Some(RyowState::NeedBase(pending_sets))
    } else {
        Some(RyowState::Resolved(cur))
    }
}

/// ⭐ v2 (F63 正确性): SERIALIZABLE 事务内的 pk 点查 → 读集记录坐标
/// (RC/非事务回 None 零开销).
pub(crate) fn sql_read_key(
    conn: &ConnState,
    db: &std::sync::Arc<str>,
    table: &str,
    pk: &[u8],
) -> Option<(String, String, Vec<u8>)> {
    conn.txn
        .as_ref()
        .filter(|t| t.iso == sql::TxnIso::Serializable)
        .map(|_| (db.to_string(), table.to_string(), pk.to_vec()))
}

/// ⭐ 审计 P2 (2026-10-17): SERIALIZABLE 事务内的**扫描**读 → 读集坐标
/// (db, table); RC/非事务回 None (零开销).
///
/// 旧实现只有 pk 点查 (`sql_read_key`) 登记读集, 范围/全表扫描的读完全不
/// 参与提交验证 → 并发事务改/删已读行不被发现 (丢失更新). 这里给出扫描
/// 聚合的坐标, 回包到达时逐行登记 (见 resp_shard 的 Rows 臂).
pub(crate) fn txn_read_ctx(
    conn: &ConnState,
    db: &std::sync::Arc<str>,
    table: &str,
) -> Option<(String, String)> {
    conn.txn
        .as_ref()
        .filter(|t| t.iso == sql::TxnIso::Serializable)
        .map(|_| (db.to_string(), table.to_string()))
}

/// ⭐ 事务 v1 (F61): 写 op 进 write_set (上限护栏; 超限自动回滚).
pub(crate) fn txn_buffer_op(conn: &mut ConnState, op: BatchOp) -> Result<(), String> {
    let (d, t, k) = op.locator();
    let key = (d.to_string(), t.to_string(), k.to_vec());
    let sz = 128 + key.2.len(); // 粗估 (values 不逐列量)
    let txn = conn.txn.as_mut().expect("txn_buffer_op 仅事务内调用");
    if txn.ops.len() >= TXN_MAX_OPS || txn.bytes + sz > TXN_MAX_BYTES {
        conn.txn = None;
        conn.txn_failed = false;
        return Err("transaction too large (rolled back)".into());
    }
    txn.ops.push(op);
    txn.index.insert(key, txn.ops.len() - 1);
    txn.bytes += sz;
    Ok(())
}

// =====================================================================
// ⭐ F71 (子查询): 非关联 WHERE 子查询编排
// =====================================================================

/// ⭐ G2 (F63): 广义聚合 SELECT — 列名解析/类型校验/计划构建后广播
/// (索引可用时 IndexScan, 否则 TableScan; PkGet 也降级广播 — 聚合需全量行,
/// 单行情形低频可接受).
#[allow(clippy::too_many_arguments)]
pub(crate) fn mysql_gen_salt(conn_id: u64, worker_id: u32) -> [u8; 20] {
    let _ = (conn_id, worker_id); // ⭐ F82: 改用 CSPRNG, 不再依赖 conn/worker 派生
    // ⭐ F82: CSPRNG (/dev/urandom) 生成 salt, 映射到可打印区间 0x21..=0x7D (兼容旧客户端).
    let rnd = crate::protocol::crypto::rand_bytes(20);
    let mut salt = [0u8; 20];
    for (b, r) in salt.iter_mut().zip(rnd) {
        *b = 0x21 + (r % 93);
    }
    salt
}
