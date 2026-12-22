//! 协程 worker 入口.

use std::cell::RefCell;
use std::collections::{HashMap, VecDeque};
use std::rc::Rc;

use super::super::*;
use super::conn::{ConnRegistry, ConnReply, conn_coro, signal_eventfd, unpark_all_conns};
use crate::protocol::mysql as my;
use scheduler::io_ops as sio;

/// 协程 worker 入口. 每 worker 1 个 Scheduler, 每连接 1 个协程.
pub(crate) fn worker_main_coro(cfg: WorkerConfig) {
    let shard_inboxes = cfg.shard_inboxes;
    let reply_bus = cfg.reply_bus;
    let worker_id = cfg.worker_id;
    let db: std::sync::Arc<str> = std::sync::Arc::from(cfg.default_db.as_str());
    let table: std::sync::Arc<str> = std::sync::Arc::from(cfg.default_table.as_str());
    let limits = cfg.limits;
    let sql_cache: SharedSqlCache =
        std::rc::Rc::new(std::cell::RefCell::new(SqlWorkerCache::default()));
    let sql_shared = cfg.sql_shared;
    let db_view = cfg.db_view;
    let inbox = cfg.inbox;
    let conn_eventfd = cfg.conn_eventfd;
    let stop = cfg.stop;
    let stats = cfg.stats;
    let conn_ids = cfg.conn_ids;
    let auth_password = cfg.auth_password;
    let auth_required = auth_password.is_some();
    let tls_config = cfg.tls_config;
    let num_shards = shard_inboxes.len();

    let sched = scheduler::SchedHandle::new(scheduler::Scheduler::new());
    sched.set_current();
    let reply_eventfd = reply_bus.eventfd();
    let stop_handle = sched.stop_handle();

    // ---- per-conn reply 注册表 (reply_dispatch 写, 连接协程读) ----
    let registry: ConnRegistry = Rc::new(RefCell::new(HashMap::new()));
    // ⭐ shutdown: 停止 reply_dispatch / 唤醒阻塞等待连接协程的信号 eventfd.
    // 只写不读 (保持 level-readable), 保证任意时刻开始等待的协程都能立即看到.
    let stop_efd = unsafe { libc::eventfd(0, libc::EFD_CLOEXEC | libc::EFD_NONBLOCK) };
    assert!(stop_efd >= 0, "stop_efd failed");

    // ============ reply_dispatch 协程: 读 reply_bus → 按 conn_id 路由 ============
    let reg_r = registry.clone();
    let reply_bus_r = reply_bus.clone();
    let sched_r = sched.clone();
    let stop_efd_r = stop_efd;
    scheduler::spawn_on(&sched_r, async move {
        let mut reply_results = Vec::with_capacity(256);
        loop {
            // 等 reply_bus 有新回包 或 stop 信号.
            let w = match sio::select_read(reply_eventfd, stop_efd_r).await {
                Ok(w) => w,
                Err(_) => break,
            };
            if w == 2 {
                break; // stop 信号 → 退出 reply_dispatch
            }
            // 消耗 reply eventfd 计数
            let mut v: u64 = 0;
            unsafe {
                libc::read(reply_eventfd, &mut v as *mut u64 as *mut libc::c_void, 8);
            }
            // drain 所有回包, 按 conn_id 路由到私有队列并 unpark 目标连接协程。
            reply_bus_r.drain_into(&mut reply_results);
            if !reply_results.is_empty() {
                for r in reply_results.drain(..) {
                    let task_id = reg_r.borrow_mut().get_mut(&r.conn_id).and_then(|entry| {
                        entry.queue.push_back(r);
                        entry.task_id
                    });
                    if let Some(task_id) = task_id {
                        scheduler::unpark(task_id);
                    }
                    // conn 已移除 (已关闭) → 回包丢弃 (client 已断开)
                }
            }
        }
        // 结束: 不 close stop_efd (所有权归 worker_main_coro, 收尾时统一 close).
    });

    // ============ new_conn_loop 协程: 收新连接 → 建 per-conn 队列 + spawn 连接协程 ============
    let sched2 = sched.clone();
    let inbox2 = inbox.clone();
    let shard_inboxes2 = shard_inboxes.clone();
    let reply_bus2 = reply_bus.clone();
    let _db2 = db.clone();
    let _table2 = table.clone();
    let limits2 = limits;
    let sql_cache2 = sql_cache.clone();
    let sql_shared2 = sql_shared.clone();
    let db_view2 = db_view.clone();
    let _auth_required2 = auth_required;
    let _tls_config2 = tls_config.clone();
    let sched3 = sched.clone();
    let worker_id2 = worker_id;
    let stop2 = stop.clone();
    let stats2 = stats.clone();
    let conn_ids2 = conn_ids.clone();
    let registry2 = registry.clone();
    let stop_efd_new = stop_efd;

    scheduler::spawn_on(&sched2, async move {
        'outer: loop {
            if stop2.load(std::sync::atomic::Ordering::Acquire) {
                stop_handle.stop();
                unpark_all_conns(&registry2);
                signal_eventfd(stop_efd_new);
                break 'outer;
            }
            // 等 conn_eventfd 可读 (acceptor 投递新连接 / manager stop 唤醒).
            if sio::poll(conn_eventfd, libc::POLLIN).await.is_err() {
                stop_handle.stop();
                stop2.store(true, std::sync::atomic::Ordering::Release);
                unpark_all_conns(&registry2);
                signal_eventfd(stop_efd_new);
                break 'outer;
            }
            let mut v: u64 = 0;
            unsafe {
                libc::read(conn_eventfd, &mut v as *mut u64 as *mut libc::c_void, 8);
            }
            if stop2.load(std::sync::atomic::Ordering::Acquire) {
                stop_handle.stop();
                unpark_all_conns(&registry2);
                signal_eventfd(stop_efd_new);
                break 'outer;
            }
            // 收新连接; 检测 acceptor 断开 (sender drop → Disconnected) → stop
            let mut new_conns: Vec<NewConn> = Vec::new();
            loop {
                match inbox2.try_recv() {
                    Ok(nc) => new_conns.push(nc),
                    Err(crossbeam_channel::TryRecvError::Disconnected) => {
                        stop_handle.stop();
                        stop2.store(true, std::sync::atomic::Ordering::Release);
                        // 唤醒所有阻塞中的连接协程与 reply_dispatch: 连接协程经
                        // ParkCurrent/unpark + stop_efd, reply_dispatch 经 stop_efd.
                        unpark_all_conns(&registry2);
                        signal_eventfd(stop_efd_new);
                        break 'outer;
                    }
                    Err(_) => break,
                }
            }
            if stop2.load(std::sync::atomic::Ordering::Acquire) {
                // new_conns 随作用域 drop, NewConn::drop 关闭尚未接收的 fd.
                stop_handle.stop();
                unpark_all_conns(&registry2);
                signal_eventfd(stop_efd_new);
                break 'outer;
            }
            for mut nc in new_conns {
                if stop2.load(std::sync::atomic::Ordering::Acquire) {
                    break;
                }
                // ⭐ 审计 P2 (2026-10-17): 连接数上限 (超限 drop NewConn 关 fd, 不建协程).
                // 协程 worker 无周期性 tick (阻塞在 conn_eventfd 的 poll 上), 故
                // idle 回收仅在 epoll worker 落地 — 见模块文档.
                let live = stats2.active_conns();
                if live >= limits2.max_connections_per_worker {
                    nlog::warn!(
                        "worker",
                        "worker-{worker_id} connection cap reached ({}), rejecting new conn",
                        limits2.max_connections_per_worker
                    );
                    continue;
                }
                let id = conn_ids2.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                // ⭐ 解耦 (Phase 3): 协议与 per-conn 配置随连接传递 (acceptor 按端口打标).
                let proto = nc.protocol;
                let fd = nc.take_fd();
                let mut state = ConnState::new(
                    fd,
                    proto,
                    nc.auth_password.is_some(),
                    nc.default_db.clone(),
                    nc.default_table.clone(),
                    sql_cache2.clone(),
                    sql_shared2.clone(),
                    reply_bus2.clone(),
                    db_view2.clone(),
                    worker_id2,
                    num_shards,
                    shard_inboxes2.clone(),
                    nc.limits,
                    nc.auth_password.clone(),
                    nc.tls_config.clone(),
                );
                // ⭐ 审计新 P1-4: 标记协程 worker (协议层据此拒绝 TLS 升级)
                state.coro_worker = true;
                // ⭐ Z2 (MySQL wire): Sql conn 建立即主动发 HandshakeV10
                if proto == ProtocolKind::Sql {
                    let salt = mysql_gen_salt(id, worker_id2);
                    state.mysql = Some(MysqlState {
                        salt,
                        phase: 0,
                        pending_db: None,
                    });
                    let greeting = my::build_handshake_v10_caps(&salt, 1, false);
                    state.send_bytes(&greeting);
                }
                // 建 per-conn reply 队列；连接协程首次 poll 时写入 task id。
                registry2.borrow_mut().insert(
                    id,
                    ConnReply {
                        queue: VecDeque::new(),
                        task_id: None,
                    },
                );
                // spawn 连接协程
                stats2.record_open();
                let stats_c = stats2.clone();
                let reg_c = registry2.clone();
                let sched_conn = sched3.clone();
                let shard_inboxes_c = shard_inboxes2.clone();
                let db_view_c = db_view2.clone();
                // ⭐ 解耦 (T3.3): per-conn 配置从 NewConn 取 (共享 worker 池).
                let db_c = nc.default_db.clone();
                let table_c = nc.default_table.clone();
                let limits_c = nc.limits;
                let sql_password_c = nc.auth_password.clone();
                let tls_c = nc.tls_config.clone();
                // ⭐ shutdown: 连接协程持有 worker 级 stop, unpark 后检查退出.
                let stop_c = stop2.clone();
                scheduler::spawn_on(&sched_conn, async move {
                    conn_coro(
                        state,
                        id,
                        worker_id2,
                        fd,
                        reg_c,
                        stop_c,
                        db_c,
                        table_c,
                        limits_c,
                        db_view_c,
                        sql_password_c,
                        shard_inboxes_c,
                        num_shards,
                        tls_c,
                        stop_efd,
                    )
                    .await;
                    stats_c.record_close();
                });
            }
        }
    });

    // ---- 驱动: 阻塞式 (io_uring 内核等待连接/reply/socket/shutdown 事件) ----
    // 空闲时所有常驻协程都有 in-flight poll SQE, drive_blocking 在 submit_and_wait(1)
    // 中睡眠, 不再 50µs 空转/固定睡眠. shutdown 时 new_conn_loop 已 unpark 连接协程
    // 并写 stop_efd 唤醒 reply_dispatch/连接协程, 所有协程退出后 registry 为空,
    // drive_blocking 自然返回; active==0 时主循环退出.
    loop {
        sched.clone().drive_blocking(usize::MAX);
        let stopped = stop.load(std::sync::atomic::Ordering::Acquire);
        if stopped && stats.active_conns() == 0 {
            break;
        }
        if stopped {
            // 兜底: 若仍有未退出的连接协程 (例如 unpark 与等待注册的竞态),
            // 再次唤醒并重写 stop_efd 后继续驱动.
            let woke = unpark_all_conns(&registry);
            signal_eventfd(stop_efd);
            if woke {
                continue;
            }
        }
        // drive_blocking 在 registry 为空时才会立即返回; 非 shutdown 正常不会走到,
        // 让出时间片防止异常状态下忙转.
        std::thread::yield_now();
    }

    // ---- 收尾 ----
    // 不在此 drive (worker 已停止调度). reply_dispatch 的 stop_efd 通知仅用于让其在
    // scheduler drop 前自然退出。reply registry 仅含内存队列，随 worker 一起释放。
    let remaining = stats.active_conns();
    if remaining > 0 {
        stats.record_close_n(remaining);
    }
    registry.borrow_mut().clear();
    // 关闭 stop_efd (reply_dispatch 协程结束时也会 close, 但 worker 也 move 了一份用于写).
    unsafe {
        libc::close(stop_efd);
    }
}
