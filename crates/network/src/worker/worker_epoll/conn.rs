//! epoll worker 连接生命周期辅助.

use super::super::*;
use super::epoll_helpers::{epoll_add, epoll_del};

/// ⭐ 审计 P2 (2026-10-17): 连接数上限 — 超限时直接关闭新 fd (不建状态),
/// 返回 true 表示已拒绝 (调用方 break/continue).
pub(super) fn reject_over_cap(
    conn_map: &HashMap<u64, ConnState>,
    limits: &crate::protocol::KvLimits,
    worker_id: u32,
) -> bool {
    if conn_map.len() < limits.max_connections_per_worker {
        return false;
    }
    nlog::warn!(
        "worker",
        "worker-{worker_id} connection cap reached ({}), rejecting new conn",
        limits.max_connections_per_worker
    );
    // 调用方 drop NewConn 时自动 close fd, 消费端不再手动 close (避免 double close).
    true
}

/// ⭐ 审计 P2 (2026-10-17): idle 连接回收 — 关掉超过 `idle_timeout_secs`
/// 没有任何读活动的连接 (客户端连上不关 / 半死连接).
pub(super) fn sweep_idle_conns(
    epoll_fd: RawFd,
    conn_map: &mut HashMap<u64, ConnState>,
    limits: &crate::protocol::KvLimits,
    worker_id: u32,
    stats: &WorkerStats,
) {
    if limits.idle_timeout_secs == 0 {
        return;
    }
    let timeout = std::time::Duration::from_secs(limits.idle_timeout_secs);
    let now = std::time::Instant::now();
    let idle: Vec<u64> = conn_map
        .iter()
        .filter(|(_, c)| now.duration_since(c.last_activity) >= timeout)
        .map(|(id, _)| *id)
        .collect();
    for id in idle {
        nlog::debug!(
            "worker",
            "worker-{worker_id} conn {id} closed: idle > {}s",
            limits.idle_timeout_secs
        );
        remove_conn(epoll_fd, conn_map, id, worker_id, stats);
    }
}

/// ⭐ 审计 P3-2 (2026-10-17): 连接建立逻辑唯一实现.
///
/// 旧实现在"循环顶部 drain"与"NEW_CONN_TOKEN 唤醒"两处**逐字重复**这段
/// (ConnState 构建 + MySQL 握手 + epoll 注册) — 任一处改动漏同步另一处即
/// 产生难查的行为分叉 (如只在一处加 idle 计时/连接上限).
#[allow(clippy::too_many_arguments)]
pub(super) fn accept_one_conn(
    epoll_fd: RawFd,
    conn_map: &mut HashMap<u64, ConnState>,
    mut new_conn: NewConn,
    id: u64,
    worker_id: u32,
    num_shards: usize,
    sql_cache: &SharedSqlCache,
    sql_shared: &std::sync::Arc<SqlSharedRoutes>,
    reply_bus: &SharedTaskReplyBus,
    db_view: &std::sync::Arc<shard_manager::DbDirView>,
    shard_inboxes: &[SharedTaskInbox],
    stats: &WorkerStats,
) {
    let proto = new_conn.protocol;
    // fd ownership 转交 ConnState, 先 disarm 防 NewConn::drop double close.
    let fd = new_conn.take_fd();
    // ⭐ 解耦 (T3.3): per-conn 配置 (limits/auth/tls) 从 NewConn 取.
    let mut state = ConnState::new(
        fd,
        proto,
        new_conn.auth_password.is_some(),
        new_conn.default_db.clone(),
        new_conn.default_table.clone(),
        sql_cache.clone(),
        sql_shared.clone(),
        reply_bus.clone(),
        db_view.clone(),
        worker_id,
        num_shards,
        shard_inboxes.to_vec(),
        new_conn.limits,
        new_conn.auth_password.clone(),
        new_conn.tls_config.clone(),
    );
    // ⭐ Z2 (MySQL wire): Sql conn 建立即主动发 HandshakeV10
    if proto == ProtocolKind::Sql {
        let salt = mysql_gen_salt(id, worker_id);
        state.send_bytes(&crate::protocol::mysql::build_handshake_v10_caps(
            &salt,
            id as u32,
            new_conn.tls_config.is_some(),
        ));
        state.mysql = Some(MysqlState {
            salt,
            phase: 0,
            pending_db: None,
        });
    }
    if std::env::var("NEXUS_EPOLL_WRITE_BUFFER").ok().as_deref() != Some("0") {
        state.enable_epoll_write_buffering();
    }
    epoll_add(epoll_fd, state.fd, id);
    conn_map.insert(id, state);
    stats.record_open();
    nlog::debug!(
        "worker",
        "worker-{worker_id} conn {id} from {}",
        new_conn.peer
    );
}

pub(crate) fn remove_conn(
    epoll_fd: RawFd,
    conn_map: &mut HashMap<u64, ConnState>,
    conn_id: u64,
    worker_id: u32,
    stats: &WorkerStats,
) {
    if let Some(conn) = conn_map.remove(&conn_id) {
        epoll_del(epoll_fd, conn.fd);
        stats.record_close();
        nlog::debug!("worker", "worker-{worker_id} conn {conn_id} closed");
    }
}
