// PG simple Query 消息处理（从 protocol_io.rs 拆出）。
use super::super::*;
use super::pg::is_empty_stmt;
use crate::protocol::pg;

#[allow(clippy::too_many_arguments)]
pub(super) fn handle_simple_query(
    conn: &mut ConnState,
    conn_id: u64,
    worker_id: u32,
    default_db: &std::sync::Arc<str>,
    db_view: &std::sync::Arc<shard_manager::DbDirView>,
    shard_inboxes: &[SharedTaskInbox],
    num_shards: usize,
    payload: Vec<u8>,
) {
    // 语句预处理: NUL 截断 + trim + 剥尾分号
    let end = payload
        .iter()
        .position(|&b| b == 0)
        .unwrap_or(payload.len());
    let text = String::from_utf8_lossy(&payload[..end]);
    // ⭐ compat: 支持 multi-statement (分号分割, 字符串/注释感知)
    let parts = sql::split_sql_statements(text.trim());
    let seq = conn.next_seq;
    conn.next_seq += 1;
    if parts.is_empty() {
        // EmptyQueryResponse + ReadyForQuery
        let mut out = Vec::new();
        out.push(b'I');
        out.extend_from_slice(&4u32.to_be_bytes());
        out.extend_from_slice(&pg::build_ready());
        conn.resp_complete(seq, out);
    } else if parts.len() == 1 && is_empty_stmt(&parts[0]) {
        // ⭐ PG 兼容: 纯注释/空语句 (如 pgx Ping 发 '-- ping')
        // → EmptyQueryResponse, 不解析
        let mut out = Vec::new();
        out.push(b'I');
        out.extend_from_slice(&4u32.to_be_bytes());
        out.extend_from_slice(&pg::build_ready());
        conn.resp_complete(seq, out);
    } else if parts.len() == 1 {
        let cur_db = conn.current_db.clone();
        match sql::parse(parts[0].as_bytes()) {
            Err(e) => conn.resp_complete(seq, sql_err_bytes(ProtocolKind::Pg, &e)),
            Ok(stmt) => sql_dispatch_stmt(
                conn,
                conn_id,
                seq,
                worker_id,
                &cur_db,
                default_db,
                db_view,
                shard_inboxes,
                num_shards,
                stmt,
            ),
        }
    } else if parts.len() > 1 {
        // ⭐ PG 兼容 (multi-statement): 顺序执行每条 (story-loom
        // 迁移整文件 Exec). DDL 走 ddl_agg 完成后推进下一条;
        // 全部完成回原 seq. 仅支持 DDL/同步语句 (DML 异步广播
        // 需聚合, 见 dispatch_multi_stmt).
        let base_sub_seq = conn.next_seq;
        let mut stmts: std::collections::VecDeque<String> = parts.into_iter().collect();
        let first = stmts.pop_front().unwrap_or_default();
        conn.multi_stmt.insert(
            seq,
            MultiStmt {
                stmts,
                base_sub_seq,
                dispatched: 0,
                error: None,
                cur_kind: 0,
                conn_id,
                cmd_bytes: Vec::new(),
            },
        );
        // 首条也占一个子 seq (base_sub_seq), 从 base+1 开始续
        conn.next_seq = base_sub_seq + 1;
        conn.multi_sub_seq.insert(base_sub_seq, seq);
        conn.dispatch_multi_one(
            conn_id,
            worker_id,
            base_sub_seq,
            &first,
            default_db,
            db_view,
            shard_inboxes,
            num_shards,
        );
    }
}
