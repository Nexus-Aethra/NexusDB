//! epoll worker 主事件循环.

use super::super::*;
use super::conn::{accept_one_conn, reject_over_cap, remove_conn, sweep_idle_conns};
use super::epoll_helpers::{epoll_add, refresh_conn_interest};

pub(crate) fn worker_main_epoll(cfg: WorkerConfig) {
    let epoll_fd = unsafe { libc::epoll_create1(libc::EPOLL_CLOEXEC) };
    assert!(epoll_fd >= 0, "epoll_create1 failed");

    let mut conn_map: HashMap<u64, ConnState> = HashMap::new();

    // 注册 reply_bus eventfd + 新连接通知 eventfd
    epoll_add(epoll_fd, cfg.reply_bus.eventfd(), REPLY_TOKEN);
    epoll_add(epoll_fd, cfg.conn_eventfd, NEW_CONN_TOKEN);

    let shard_inboxes = cfg.shard_inboxes;
    let reply_bus = cfg.reply_bus;
    let worker_id = cfg.worker_id;
    // ⭐ 热路径优化: db/table 一次性转 Arc<str>, 每 op 仅引用计数 clone
    let db: std::sync::Arc<str> = std::sync::Arc::from(cfg.default_db.as_str());
    let _table: std::sync::Arc<str> = std::sync::Arc::from(cfg.default_table.as_str());
    // ⭐ W1: SQL worker 级共享缓存 (schema + 索引路由; 单线程 Rc<RefCell>)
    let sql_cache: SharedSqlCache =
        std::rc::Rc::new(std::cell::RefCell::new(SqlWorkerCache::default()));
    // ⭐ ORM-B2: 进程级共享路由缓存 (server 注入, 跨 worker/门面)
    let sql_shared = cfg.sql_shared;
    // ⭐ D3 (分库): SELECT n → db name 翻译视图
    let db_view = cfg.db_view;
    let inbox = cfg.inbox;
    let conn_eventfd = cfg.conn_eventfd;
    let stop = cfg.stop;
    let stats = cfg.stats;
    let conn_ids = cfg.conn_ids;
    // ⭐ 审计 P2 (2026-10-17): 连接数上限 + idle 回收阈值 (旧实现 limits 在此
    // 被丢弃, 连接可无限堆积且半死连接永不回收).
    let limits = cfg.limits;
    let auth_password = cfg.auth_password;
    let _auth_required = auth_password.is_some();
    let _tls_config = cfg.tls_config; // ⭐ F83: None = 明文门面
    let num_shards = shard_inboxes.len();

    let mut events = vec![libc::epoll_event { events: 0, u64: 0 }; 256];
    // ⭐ 审计 P2 (2026-10-17): idle 扫描节流 (主循环 100ms 一轮, 没必要每轮扫)
    let mut last_idle_sweep = std::time::Instant::now();
    // Reused reply buffer: TaskReplyBus can wake the worker many times per
    // second under pipelines, so allocating one Vec per wake is avoidable.
    let mut reply_results = Vec::with_capacity(256);

    loop {
        stats.heartbeat();
        if stop.load(std::sync::atomic::Ordering::Acquire) {
            break;
        }
        // 检查新连接 (非阻塞; eventfd 另有精确唤醒, 这里是兑底)
        // ⭐ 退出条件: acceptor 侧 sender 已 drop (shutdown) 且无存活连接
        let mut inbox_disconnected = false;
        loop {
            match inbox.try_recv() {
                Ok(new_conn) => {
                    if stop.load(std::sync::atomic::Ordering::Acquire) {
                        break;
                    }
                    // ⭐ 审计 P2 (2026-10-17): 连接数上限 (超限 drop NewConn 关 fd)
                    if reject_over_cap(&conn_map, &limits, worker_id) {
                        continue;
                    }
                    let id = conn_ids.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    accept_one_conn(
                        epoll_fd,
                        &mut conn_map,
                        new_conn,
                        id,
                        worker_id,
                        num_shards,
                        &sql_cache,
                        &sql_shared,
                        &reply_bus,
                        &db_view,
                        &shard_inboxes,
                        &stats,
                    );
                }
                Err(crossbeam_channel::TryRecvError::Empty) => break,
                Err(crossbeam_channel::TryRecvError::Disconnected) => {
                    inbox_disconnected = true;
                    break;
                }
            }
        }
        if stop.load(std::sync::atomic::Ordering::Acquire) || inbox_disconnected {
            // stop 由 WorkerManager 置位 (缩容/关闭); inbox 断开表示连接源已释放.
            // 剩余连接随 conn_map drop 一并 close (TcpStream drop), 计数在收尾统一扣减.
            break;
        }

        // 所有事件源 (conn readable / reply_bus / 新连接) 都有 eventfd/fd 精确唤醒,
        // 100ms timeout 仅兑底.
        // ⭐ 审计 P2 (2026-10-17): idle 连接回收 (1s 节流; 主循环本就 ≤100ms 一轮)
        if last_idle_sweep.elapsed() >= std::time::Duration::from_secs(1) {
            sweep_idle_conns(epoll_fd, &mut conn_map, &limits, worker_id, &stats);
            last_idle_sweep = std::time::Instant::now();
        }

        let n =
            unsafe { libc::epoll_wait(epoll_fd, events.as_mut_ptr(), events.len() as i32, 100) };
        if n < 0 {
            let err = std::io::Error::last_os_error();
            if err.kind() == std::io::ErrorKind::Interrupted {
                continue;
            }
            break;
        }

        for ev in events.iter().take(n as usize) {
            let token = ev.u64;

            if token == REPLY_TOKEN {
                // shard 有回复: drain bus, 按协议分发
                reply_bus.drain_into(&mut reply_results);
                for r in reply_results.drain(..) {
                    let mut close_conn = false;
                    if let Some(conn) = conn_map.get_mut(&r.conn_id) {
                        close_conn = dispatch_conn_reply(
                            conn,
                            r.conn_id,
                            r.req_id,
                            r.group,
                            &r.result,
                            worker_id,
                            &db,
                            &db_view,
                            &shard_inboxes,
                            num_shards,
                        );
                        if conn.output_overflowed {
                            close_conn = true;
                        } else {
                            refresh_conn_interest(epoll_fd, r.conn_id, conn);
                        }
                    }
                    if close_conn {
                        remove_conn(epoll_fd, &mut conn_map, r.conn_id, worker_id, &stats);
                    }
                }
            } else if token == NEW_CONN_TOKEN {
                // 新连接通知: 消耗 eventfd 计数 (nonblocking), 连接在循环顶部 try_recv 接收
                let mut v: u64 = 0;
                unsafe {
                    libc::read(conn_eventfd, &mut v as *mut u64 as *mut libc::c_void, 8);
                }
                while let Ok(new_conn) = inbox.try_recv() {
                    if stop.load(std::sync::atomic::Ordering::Acquire) {
                        break;
                    }
                    // ⭐ 审计 P2 (2026-10-17): 连接数上限 (超限 drop NewConn 关 fd)
                    if reject_over_cap(&conn_map, &limits, worker_id) {
                        continue;
                    }
                    let id = conn_ids.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    accept_one_conn(
                        epoll_fd,
                        &mut conn_map,
                        new_conn,
                        id,
                        worker_id,
                        num_shards,
                        &sql_cache,
                        &sql_shared,
                        &reply_bus,
                        &db_view,
                        &shard_inboxes,
                        &stats,
                    );
                }
            } else {
                // conn 可读/可写: read drives requests; EPOLLOUT drains a slow
                // client's buffered replies without spinning this worker.
                let conn_id = token;
                let mut should_remove = false;
                if let Some(conn) = conn_map.get_mut(&conn_id) {
                    let flags = ev.events as i32;
                    if flags & (libc::EPOLLERR | libc::EPOLLHUP | libc::EPOLLRDHUP) != 0 {
                        should_remove = true;
                    }
                    if !should_remove && flags & libc::EPOLLOUT != 0 {
                        should_remove = !conn.flush_pending_output();
                    }
                    // flush 完成后才满足 close_after_flush 的连接在这里回收
                    // (dispatch 时因仍有待写缓冲而返回 false 的情况)。
                    if !should_remove && conn.resp_should_close() {
                        should_remove = true;
                    }
                    if !should_remove && flags & libc::EPOLLIN != 0 {
                        match conn.recv() {
                            Ok(true) => {
                                // ⭐ 解耦 (T3.3): per-conn 配置 (auth/db/table/limits/tls) 克隆后使用,
                                // 避免 &conn 与 &mut conn 同时借用 (process_*_input 需要两者).
                                let (auth_pw, d_db, d_tbl, lim, tls) = (
                                    conn.auth_password.clone(),
                                    conn.reply_default_db.clone(),
                                    conn.default_table.clone(),
                                    conn.limits,
                                    conn.tls_config.clone(),
                                );
                                // ⭐ 审计 P3-3: 协议分派收敛到公共层 (与协程 worker 共用).
                                let d = ConnDispatch {
                                    conn_id,
                                    worker_id,
                                    db: &d_db,
                                    table: &d_tbl,
                                    limits: &lim,
                                    auth_pw: &auth_pw,
                                    tls: &tls,
                                    db_view: &db_view,
                                    shard_inboxes: &shard_inboxes,
                                    num_shards,
                                };
                                should_remove = dispatch_conn_input(conn, &d);
                            }
                            Ok(false) => should_remove = true, // EOF
                            Err(_) => should_remove = true,
                        }
                    }
                    if conn.output_overflowed {
                        should_remove = true;
                    }
                    if !should_remove {
                        refresh_conn_interest(epoll_fd, conn_id, conn);
                    }
                }
                if should_remove {
                    remove_conn(epoll_fd, &mut conn_map, conn_id, worker_id, &stats);
                }
            }
        }
    }

    let remaining = conn_map.len();
    conn_map.clear();
    stats.record_close_n(remaining);
    // conn_eventfd 由 WorkerManager 的 OwnedFd 持有并统一关闭, 这里只关本地 epoll fd.
    unsafe {
        libc::close(epoll_fd);
    }
}
