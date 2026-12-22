//! 协程 worker 的连接注册表、唤醒辅助与单连接协程.

use std::cell::RefCell;
use std::collections::{HashMap, VecDeque};
use std::rc::Rc;

use super::super::*;
use super::wait::{ConnWait, ConnWake, RecvOrStop, RecvWake};

/// 每连接的 reply 队列 + 本地 scheduler task id.
pub(super) struct ConnReply {
    pub(super) queue: VecDeque<shard_manager::TaskResult>,
    pub(super) task_id: Option<usize>,
}

/// 所有访问均发生在同一 worker 的 scheduler thread，不需要 Mutex。
pub(super) type ConnRegistry = Rc<RefCell<HashMap<u64, ConnReply>>>;

/// 唤醒一个 eventfd (nonblocking; 用于 shutdown 唤醒阻塞等待的协程).
pub(super) fn signal_eventfd(fd: RawFd) {
    let val: u64 = 1;
    unsafe {
        libc::write(fd, &val as *const u64 as *const libc::c_void, 8);
    }
}

/// 唤醒所有已注册连接协程 (必须遍历全部, 不能 any() 短路).
pub(super) fn unpark_all_conns(registry: &ConnRegistry) -> bool {
    let mut woke = false;
    for entry in registry.borrow().values() {
        if let Some(task_id) = entry.task_id {
            woke |= scheduler::unpark(task_id);
        }
    }
    woke
}

/// 单连接协程: 循环等待 socket 可读 或 本连接 reply 到达, 处理之.
///
/// socket 可读 → `recv_async` (io_uring) 读入 read_buf → 同步协议处理 (push shard).
/// reply 到达 → scheduler unpark → drain 自己队列 → `handle_resp_shard_result`.
#[allow(clippy::too_many_arguments)]
pub(super) async fn conn_coro(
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
