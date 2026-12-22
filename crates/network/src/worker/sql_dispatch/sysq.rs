//! System-query statement dispatch.

use super::super::sql_sysquery::{SysQuerySpec, sysq_render_dblist};
use super::super::*;
use super::planner::{is_segment_stats_spec, start_segment_stats_query};

#[allow(clippy::too_many_arguments)]
pub(super) fn dispatch_system_query(
    conn: &mut ConnState,
    conn_id: u64,
    seq: u64,
    worker_id: u32,
    db: &std::sync::Arc<str>,
    default_db: &std::sync::Arc<str>,
    db_view: &std::sync::Arc<shard_manager::DbDirView>,
    shard_inboxes: &[SharedTaskInbox],
    num_shards: usize,
    catalog: String,
    table: String,
    cols: Vec<String>,
    conds: Pred<Cond>,
    order: Vec<(String, bool)>,
    limit: Option<u32>,
    offset: Option<u32>,
) {
    let spec = SysQuerySpec {
        catalog,
        table,
        cols,
        conds,
        order,
        limit,
        offset,
        exists: false,
    };
    // Segment store 观测表 (需全 shard 广播聚合, 不是单 shard catalog).
    if is_segment_stats_spec(&spec) {
        start_segment_stats_query(
            conn,
            conn_id,
            seq,
            worker_id,
            db,
            shard_inboxes,
            num_shards,
            spec,
        );
    } else if spec.needs_catalog() {
        // 纯 db 列表的虚拟表 (schemata / pg_namespace) → 零任务直接合成;
        // 需表/列元数据的 → 发 CatalogDump 挂起
        conn.sql_sysq.insert(seq, spec);
        let op = BatchOp::CatalogDump { db: db.clone() };
        let sid = hash_route_key(db, "", &[], num_shards);
        push_task_grouped(conn_id, seq, worker_id, sid as u32, sid, op, shard_inboxes);
    } else {
        let mut dbs: Vec<(String, u16)> = db_view
            .all_with_page_size()
            .into_iter()
            .map(|(name, page_size)| (name.to_string(), page_size))
            .collect();
        // default 库隐式不入 resolver — 补入 (旧 8B DB 默认 16 KiB).
        if !dbs.iter().any(|(d, _)| d.as_str() == default_db.as_ref()) {
            dbs.push((default_db.to_string(), storage::TABLE_DEFAULT_PAGE_SIZE));
        }
        let bin = conn.mysql_binary.remove(&seq);
        let bytes = sysq_render_dblist(conn.proto, bin, &spec, &dbs);
        conn.resp_complete(seq, bytes);
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) fn dispatch_exists_stub(
    conn: &mut ConnState,
    conn_id: u64,
    seq: u64,
    worker_id: u32,
    db: &std::sync::Arc<str>,
    default_db: &std::sync::Arc<str>,
    db_view: &std::sync::Arc<shard_manager::DbDirView>,
    shard_inboxes: &[SharedTaskInbox],
    num_shards: usize,
    inner: Box<SqlStmt>,
) {
    match *inner {
        SqlStmt::SystemQuery {
            catalog,
            table,
            cols,
            conds,
            order,
            limit,
            offset,
            ..
        } => {
            let spec = SysQuerySpec {
                catalog,
                table,
                cols,
                conds,
                order,
                limit,
                offset,
                exists: true,
            };
            if is_segment_stats_spec(&spec) {
                start_segment_stats_query(
                    conn,
                    conn_id,
                    seq,
                    worker_id,
                    db,
                    shard_inboxes,
                    num_shards,
                    spec,
                );
            } else if spec.needs_catalog() {
                conn.sql_sysq.insert(seq, spec);
                let op = BatchOp::CatalogDump { db: db.clone() };
                let sid = hash_route_key(db, "", &[], num_shards);
                push_task_grouped(conn_id, seq, worker_id, sid as u32, sid, op, shard_inboxes);
            } else {
                let mut dbs: Vec<(String, u16)> = db_view
                    .all_with_page_size()
                    .into_iter()
                    .map(|(name, page_size)| (name.to_string(), page_size))
                    .collect();
                if !dbs.iter().any(|(d, _)| d.as_str() == default_db.as_ref()) {
                    dbs.push((default_db.to_string(), storage::TABLE_DEFAULT_PAGE_SIZE));
                }
                let bin = conn.mysql_binary.remove(&seq);
                let bytes = sysq_render_dblist(conn.proto, bin, &spec, &dbs);
                conn.resp_complete(seq, bytes);
            }
        }
        _ => {
            conn.resp_complete(
                seq,
                sql_err_bytes(
                    conn.proto,
                    "EXISTS over non-system query not supported (v1)",
                ),
            );
        }
    }
}
