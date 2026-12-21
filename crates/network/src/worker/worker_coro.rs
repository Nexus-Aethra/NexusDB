//! ⭐ 协程 worker (2026-08): 每 worker 一个自研 Scheduler, 每连接一个协程.
//!
//! **架构**: 与 epoll worker (`worker_main_epoll`) 等价的事件驱动模型, 但:
//! - 事件源用 io_uring (而非 epoll): 连接协程 `select_read(socket, per_conn_reply_eventfd)`
//!   同时等待"连接可读"与"本连接 shard 回包", 替代 epoll 的 conn readable + REPLY_TOKEN.
//! - **多连接 reply 路由**: `reply_dispatch` 协程统一读 reply_bus, 按 `conn_id` 把回包
//!   投递到每连接的私有队列并写其 per-conn eventfd 精确唤醒对应连接协程 —
//!   避免多个连接协程共享 reply_bus 的 drain 竞争 (会抢走/丢弃他人回包).
//! - 每连接一个协程, 协程持有自己的 `ConnState` (Rc<RefCell> 保留, 单线程 executor).
//! - 协议处理仍为同步 (`process_*_input` 纯解析→push→返回, 回包走事件驱动),
//!   因此只需把"读 socket"与"等 reply"替换为 io_uring await.
//!
//! **范围 (Phase 1b/1c)**: 支持全部 5 种协议门面 (SQL/RESP/PG/HTTP/Binary).
//! SQL 连接建立即发 HandshakeV10; RESP/PG 由客户端先发言; 回包按协议分发
//! (SQL/PG/HTTP 走 handle_resp_shard_result 聚合, RESP 走 process_resp_input,
//! Binary 直发 batch 结果).
//!
//! **全局共享 worker 池 (Phase 3)**: 多协议 server 共享同一批 worker
//! (`SharedWorkerPool`), 线程数 = 用户配置, 不随协议数膨胀. 协议与 per-conn
//! 配置 (default_db/limits/auth/tls) 随 `NewConn` 传递, worker 按连接上下文
//! 处理对应协议 (不再从 cfg 取固定值).
//!
//! **可回退**: 与 `worker_main_epoll` 并存, 通过 server.rs 的 env 开关选择.

use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};

use super::*;
use crate::protocol::mysql as my;
use scheduler::io_ops as sio;
use std::cell::RefCell;
use std::rc::Rc;

/// 每连接的 reply 队列 + 本地 scheduler task id.
struct ConnReply {
    queue: VecDeque<shard_manager::TaskResult>,
    task_id: Option<usize>,
}

/// 所有访问均发生在同一 worker 的 scheduler thread，不需要 Mutex。
type ConnRegistry = Rc<RefCell<HashMap<u64, ConnReply>>>;

/// 唤醒一个 eventfd (nonblocking; 用于 shutdown 唤醒阻塞等待的协程).
fn signal_eventfd(fd: RawFd) {
    let val: u64 = 1;
    unsafe {
        libc::write(fd, &val as *const u64 as *const libc::c_void, 8);
    }
}

/// 唤醒所有已注册连接协程 (必须遍历全部, 不能 any() 短路).
fn unpark_all_conns(registry: &ConnRegistry) -> bool {
    let mut woke = false;
    for entry in registry.borrow().values() {
        if let Some(task_id) = entry.task_id {
            woke |= scheduler::unpark(task_id);
        }
    }
    woke
}

/// 连接协程等待结果.
enum ConnWake {
    /// socket 上有可读/可写/挂断事件 (mask 为 libc::POLL* 位).
    Fd(u32),
    /// 本连接 reply 队列被 unpark 唤醒.
    Reply,
    /// worker shutdown 唤醒.
    Stop,
    /// fd/poll 错误.
    Error,
}

/// 同时等待: socket 事件 (可选) + reply unpark + worker shutdown eventfd.
///
/// 所有等待都注册 ParkCurrent, 因此 new_conn_loop 的 unpark 一定能把
/// 连接协程从任意等待点唤醒并检查 stop; stop_efd 提供第二重唤醒保证.
struct ConnWait {
    fd_poll: Option<Pin<Box<dyn Future<Output = std::io::Result<u32>>>>>,
    stop_poll: Pin<Box<dyn Future<Output = std::io::Result<u32>>>>,
    park: Pin<Box<dyn Future<Output = ()>>>,
}

impl ConnWait {
    fn new(fd: RawFd, events: libc::c_short, stop_efd: RawFd) -> Self {
        let fd_poll: Option<Pin<Box<dyn Future<Output = std::io::Result<u32>>>>> = if events != 0 {
            Some(Box::pin(sio::poll(fd, events)))
        } else {
            None
        };
        let stop_poll: Pin<Box<dyn Future<Output = std::io::Result<u32>>>> =
            Box::pin(sio::poll(stop_efd, libc::POLLIN));
        let park: Pin<Box<dyn Future<Output = ()>>> = Box::pin(scheduler::park_current_coroutine());
        Self {
            fd_poll,
            stop_poll,
            park,
        }
    }
}

impl Future for ConnWait {
    type Output = ConnWake;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.as_mut().get_mut();
        // 先注册 unpark waker, 避免 poll 注册前 reply 到达丢唤醒.
        if let Poll::Ready(()) = this.park.as_mut().poll(cx) {
            return Poll::Ready(ConnWake::Reply);
        }
        // shutdown 优先于 socket 事件: stop_efd 已就绪时不得再消费新 fd 事件.
        match this.stop_poll.as_mut().poll(cx) {
            Poll::Ready(Ok(_)) => return Poll::Ready(ConnWake::Stop),
            Poll::Ready(Err(_)) => return Poll::Ready(ConnWake::Error),
            Poll::Pending => {}
        }
        if let Some(fd_poll) = this.fd_poll.as_mut() {
            match fd_poll.as_mut().poll(cx) {
                Poll::Ready(Ok(mask)) => return Poll::Ready(ConnWake::Fd(mask)),
                Poll::Ready(Err(_)) => return Poll::Ready(ConnWake::Error),
                Poll::Pending => {}
            }
        }
        Poll::Pending
    }
}

/// 协程读 socket 的结果: 读完成/出错 或 worker shutdown.
enum RecvWake {
    Read(std::io::Result<bool>),
    Stop,
}

/// 同时等待 socket io_uring read 与 worker shutdown eventfd.
///
/// 防止 shutdown 时连接协程卡在未完成的 read SQE 上无法退出; read 完成时
/// 丢弃 stop_poll 会取消其残留 SQE (tombstone 吸收迟到 CQE).
struct RecvOrStop<'a> {
    read: Pin<Box<dyn Future<Output = std::io::Result<bool>> + 'a>>,
    stop_poll: Pin<Box<dyn Future<Output = std::io::Result<u32>>>>,
}

impl<'a> RecvOrStop<'a> {
    fn new(conn: &'a mut ConnState, stop_efd: RawFd) -> Self {
        Self {
            read: Box::pin(conn.recv_async()),
            stop_poll: Box::pin(sio::poll(stop_efd, libc::POLLIN)),
        }
    }
}

impl Future for RecvOrStop<'_> {
    type Output = RecvWake;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.as_mut().get_mut();
        // shutdown 优先: 即使 read 同时可完成也立即返回 Stop, 由 drop 取消读 SQE.
        match this.stop_poll.as_mut().poll(cx) {
            Poll::Ready(Ok(_)) | Poll::Ready(Err(_)) => return Poll::Ready(RecvWake::Stop),
            Poll::Pending => {}
        }
        match this.read.as_mut().poll(cx) {
            Poll::Ready(r) => Poll::Ready(RecvWake::Read(r)),
            Poll::Pending => Poll::Pending,
        }
    }
}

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

/// 单连接协程: 循环等待 socket 可读 或 本连接 reply 到达, 处理之.
///
/// socket 可读 → `recv_async` (io_uring) 读入 read_buf → 同步协议处理 (push shard).
/// reply 到达 → scheduler unpark → drain 自己队列 → `handle_resp_shard_result`.
#[allow(clippy::too_many_arguments)]
async fn conn_coro(
    mut conn: ConnState,
    conn_id: u64,
    worker_id: u32,
    fd: std::os::unix::io::RawFd,
    registry: ConnRegistry,
    stop: std::sync::Arc<std::sync::atomic::AtomicBool>,
    db: std::sync::Arc<str>,
    table: std::sync::Arc<str>,
    limits: KvLimits,
    db_view: std::sync::Arc<shard_manager::DbDirView>,
    sql_password: Option<String>,
    shard_inboxes: Vec<SharedTaskInbox>,
    num_shards: usize,
    tls_config: Option<std::sync::Arc<rustls::ServerConfig>>,
    stop_efd: std::os::unix::io::RawFd,
) {
    let task_id = scheduler::current_task_id();
    if let Some(entry) = registry.borrow_mut().get_mut(&conn_id) {
        entry.task_id = Some(task_id);
    } else {
        return;
    }
    loop {
        // ⭐ shutdown: 在进入任何等待前先检查, 避免 stop 置位后 unpark 已错过仍挂起.
        if stop.load(std::sync::atomic::Ordering::Acquire) {
            break;
        }
        if conn.output_overflowed {
            break;
        }

        // 1. 非阻塞 flush 输出缓冲 (协程 worker 的输出绝不在调度线程 sleep/spin).
        if conn.has_pending_output() && !conn.flush_pending_output() {
            break;
        }
        if conn.output_overflowed {
            break;
        }
        // flush 完成后 close_after_flush 的连接在此退出 (协议回复已全部发出).
        if conn.resp_should_close() {
            break;
        }

        // 2. 优先处理本连接已到达的 shard 回包 (不等待 socket).
        let has_reply = registry
            .borrow()
            .get(&conn_id)
            .is_some_and(|entry| !entry.queue.is_empty());
        if has_reply {
            let mut close = false;
            loop {
                let r = {
                    let mut reg = registry.borrow_mut();
                    reg.get_mut(&conn_id).and_then(|e| e.queue.pop_front())
                };
                let Some(r) = r else { break };
                close = dispatch_conn_reply(
                    &mut conn,
                    conn_id,
                    r.req_id,
                    r.group,
                    &r.result,
                    worker_id,
                    &db,
                    &db_view,
                    &shard_inboxes,
                    num_shards,
                ) || close;
                if conn.output_overflowed {
                    break;
                }
            }
            if conn.output_overflowed {
                break;
            }
            if close && conn.resp_should_close() {
                break;
            }
            // 回包可能产生了待写字节, 回到顶部 flush.
            continue;
        }

        // 3. 等待: socket 事件 / reply unpark / shutdown.
        // close_after_flush 后不再监听 POLLIN (不消费新输入), 只在仍有待写
        // 字节时等 POLLOUT; 无待写时仅等 reply unpark/stop.
        let want_write = conn.has_pending_output();
        let events = if conn.close_after_flush {
            if want_write { libc::POLLOUT } else { 0 }
        } else if want_write {
            libc::POLLIN | libc::POLLOUT
        } else {
            libc::POLLIN
        };
        match ConnWait::new(fd, events, stop_efd).await {
            ConnWake::Stop | ConnWake::Error => break,
            ConnWake::Reply => continue,
            ConnWake::Fd(mask) => {
                // shutdown 可能刚置位: 不再消费新输入.
                if stop.load(std::sync::atomic::Ordering::Acquire) {
                    break;
                }
                if mask & (libc::POLLERR as u32 | libc::POLLNVAL as u32) != 0 {
                    break;
                }
                if mask & libc::POLLOUT as u32 != 0 {
                    // 可写: 回顶部 flush 缓冲.
                    continue;
                }
                if mask & libc::POLLIN as u32 != 0 {
                    if conn.close_after_flush {
                        // 不再解析新输入; 回顶部等待 flush/关闭条件.
                        continue;
                    }
                    // socket 可读: 读数据 (可与 shutdown 竞争取消) → 协议处理
                    let outcome = RecvOrStop::new(&mut conn, stop_efd).await;
                    if stop.load(std::sync::atomic::Ordering::Acquire) {
                        break;
                    }
                    match outcome {
                        RecvWake::Stop => break,
                        RecvWake::Read(Ok(true)) => {
                            // ⭐ 审计 P3-3: 协议分派收敛到公共层 (与 epoll worker 共用).
                            let d = ConnDispatch {
                                conn_id,
                                worker_id,
                                db: &db,
                                table: &table,
                                limits: &limits,
                                auth_pw: &sql_password,
                                tls: &tls_config,
                                db_view: &db_view,
                                shard_inboxes: &shard_inboxes,
                                num_shards,
                            };
                            if dispatch_conn_input(&mut conn, &d) {
                                break;
                            }
                        }
                        RecvWake::Read(Ok(false)) => break, // EOF
                        RecvWake::Read(Err(_)) => break,
                    }
                } else if mask & libc::POLLHUP as u32 != 0 {
                    break;
                }
            }
        }
    }

    // 连接协程结束: 移除 registry 条目。
    registry.borrow_mut().remove(&conn_id);
    // ConnState drop 会关闭其持有的 TcpStream (fd 所有权已转给 ConnState), 不在此手动 close.
}
