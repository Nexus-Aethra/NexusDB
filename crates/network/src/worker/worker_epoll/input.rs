//! Binary 与 RESP 协议输入解析.

use super::super::*;
use super::epoll_helpers::peek_req_id;

// ===== Binary 协议输入处理 =====

#[allow(clippy::too_many_arguments)]
pub(crate) fn process_binary_input(
    conn: &mut ConnState,
    conn_id: u64,
    worker_id: u32,
    db: &std::sync::Arc<str>,
    table: &std::sync::Arc<str>,
    limits: &KvLimits,
    shard_inboxes: &[SharedTaskInbox],
    num_shards: usize,
) {
    let proto = BinaryProtocol::new();
    // A recv buffer often contains a Binary pipeline.  Preserve per-shard
    // input order while submitting each shard's group through one inbox wakeup
    // after parsing, rather than paying an atomic pending increment per frame.
    let mut task_batches: Vec<Vec<ShardTask>> = (0..num_shards).map(|_| Vec::new()).collect();
    // ⭐ 热路径优化: 游标推进, 循环末一次 drain — 消 pipeline 下
    // 每帧 memmove 尾部字节的 O(n²).
    let mut cursor = 0usize;
    loop {
        match proto.decode_request(&conn.read_buf[cursor..]) {
            Ok(DecodeOutcome::Complete { consumed, value }) => {
                let req_id = peek_req_id(&conn.read_buf[cursor..cursor + consumed]);
                cursor += consumed;
                // ⭐ 长度校验: 超限不进 shard, 直接回 error 帧
                if let Err(msg) = validate_request(&value, limits) {
                    conn.send_binary_response(req_id, &Response::Error(msg));
                    continue;
                }
                let op = request_to_batch_op(value, db, table);
                let shard_id = hash_route_op(&op, num_shards);
                task_batches[shard_id].push(ShardTask {
                    conn_id,
                    req_id,
                    worker_id,
                    group: 0,
                    op,
                });
            }
            Ok(DecodeOutcome::NeedMore) => break,
            Err(_) => {
                // ⭐ 审计 P3-11 (2026-10-17): 解码错误不再静默重同步 —
                // 旧实现只跳 1 字节继续, 客户端收不到任何错误帧也无指标,
                // 协议错乱会被当成"请求丢失". 现在: 计数 + 回一个错误帧,
                // 再按原策略重同步 (二进制流无可靠边界, 跳 1 字节仍是唯一选择).
                crate::metrics::BINARY_DECODE_ERRORS
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                let err_id = peek_req_id(
                    &conn.read_buf[cursor..cursor + 4.min(conn.read_buf.len() - cursor)],
                );
                conn.send_binary_response(
                    err_id,
                    &crate::protocol::Response::Error("malformed binary frame".into()),
                );
                if cursor < conn.read_buf.len() {
                    cursor += 1; // 重同步: 跳过 1 字节
                } else {
                    break;
                }
            }
        }
    }
    if cursor > 0 {
        conn.read_buf.drain(..cursor);
    }
    for (inbox, tasks) in shard_inboxes.iter().zip(task_batches) {
        inbox.push_batch_spin(tasks);
    }
}

// ===== RESP 协议输入处理 =====

#[allow(clippy::too_many_arguments)]
pub(crate) fn process_resp_input(
    conn: &mut ConnState,
    conn_id: u64,
    worker_id: u32,
    db_view: &std::sync::Arc<shard_manager::DbDirView>,
    table: &std::sync::Arc<str>,
    limits: &KvLimits,
    auth_password: &Option<String>,
    shard_inboxes: &[SharedTaskInbox],
    num_shards: usize,
) {
    let codec = RespCodec::new();
    // ⭐ 热路径优化: 游标推进, 循环末一次 drain (pipeline 下免每命令 memmove)
    let mut cursor = 0usize;
    loop {
        if conn.close_after_flush {
            // QUIT/协议错误后不再解析后续输入
            conn.read_buf.clear();
            cursor = 0;
            break;
        }
        match codec.decode_command(&conn.read_buf[cursor..]) {
            Ok(DecodeOutcome::Complete { consumed, value }) => {
                cursor += consumed;
                // ⭐ D3 (分库): 每命令取当前连接 db (SELECT 可在 pipeline 中切换)
                let cur_db = conn.current_db.clone();
                dispatch_resp_command(
                    conn,
                    conn_id,
                    worker_id,
                    &cur_db,
                    table,
                    limits,
                    auth_password,
                    db_view,
                    shard_inboxes,
                    num_shards,
                    value,
                );
            }
            Ok(DecodeOutcome::NeedMore) => break,
            Err(msg) => {
                // RESP 流错位无法重新同步: 回 error 后关连接
                let seq = conn.next_seq;
                conn.next_seq += 1;
                let bytes = codec.encode_error(&msg);
                conn.resp_complete(seq, bytes);
                conn.close_after_flush = true;
                conn.read_buf.clear();
                cursor = 0;
                break;
            }
        }
    }
    if cursor > 0 {
        conn.read_buf.drain(..cursor);
    }
    // 单 key 命令在本次 recv 内按 shard 合并投递；若输入里有 MGET/MSET 等
    // 分组命令，dispatcher 已在其直接投递前先调用同一 flush 作为顺序屏障。
    conn.flush_resp_tasks(shard_inboxes);
}
