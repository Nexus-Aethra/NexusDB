// RESP dispatch 子模块：pipeline。
use super::super::*;

/// 分发单条 RESP 命令: 本地命令直接回 (占 seq 进重排缓冲), KV 命令进 shard.
#[allow(clippy::too_many_arguments)]
pub(crate) fn push_task(
    conn: &mut ConnState,
    conn_id: u64,
    req_id: u64,
    worker_id: u32,
    mut op: BatchOp,
    shard_inboxes: &[SharedTaskInbox],
    num_shards: usize,
) {
    // ⭐ T2 (分表): 单 key op 统一在此按 "table:key" 冒号前缀选表 (单点重写;
    // 无前缀保持构造时的 default 表). Multi op 由 dispatch 预分组时已解析.
    if let Some((tbl, key)) = op.table_key_mut()
        && let Some(pos) = split_table_key(key)
    {
        let prefix = key[..pos].to_vec();
        *tbl = conn.table_arc(&prefix);
        key.drain(..=pos);
    }
    let shard_id = hash_route_op(&op, num_shards);
    let task = ShardTask {
        conn_id,
        req_id,
        worker_id,
        group: 0,
        op,
    };
    if conn.proto == ProtocolKind::Resp {
        conn.defer_resp_task(shard_id, task, shard_inboxes.len());
    } else {
        shard_inboxes[shard_id].push_spin(task);
    }
}

/// ⭐ MGET/MSET: 定向 push 到指定 shard, 带组号 (聚合回填用).
pub(crate) fn push_task_grouped(
    conn_id: u64,
    req_id: u64,
    worker_id: u32,
    group: u32,
    shard_id: usize,
    op: BatchOp,
    shard_inboxes: &[SharedTaskInbox],
) {
    shard_inboxes[shard_id].push_spin(ShardTask {
        conn_id,
        req_id,
        worker_id,
        group,
        op,
    });
}

/// key 级路由 (与 hash_route_op 同 hash 逻辑, 分组场景用).
///
/// ⭐ 审计 P2 (2026-10-17): 委托 `shard_manager::router::route_hash` — 旧实现
/// 在这里第三份复制同一哈希, 任一处漂移都会让同一 key 的写入路由与读集验证 /
/// 索引查询落到不同 shard (写成功却查不到).
pub(crate) fn hash_route_key(db: &str, table: &str, key: &[u8], num_shards: usize) -> usize {
    // ⭐ 推理地基 P0: 走进程级生效路由, 而不是写死哈希.
    //
    // 服务端 (ShardManager) 与 worker 必须用**同一份**配置决定 shard, 否则
    // 同一 key 的写与读会落到不同 shard ("写成功却查不到"). 未显式登记配置时
    // route_active 等价于 route_hash —— 默认行为逐位不变.
    shard_manager::router::route_active(db, table, key, num_shards)
}
