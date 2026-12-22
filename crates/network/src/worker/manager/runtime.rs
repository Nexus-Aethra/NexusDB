// WorkerManager 线程启动与配置构造辅助。
use super::*;

pub(super) fn supervisor_loop(weak: Weak<WorkerManager>, wake: Arc<SupervisorWake>) {
    loop {
        let Some(mgr) = weak.upgrade() else {
            break;
        };
        if mgr.shutdown.load(Ordering::Acquire) {
            break;
        }
        let tick = mgr.tick_duration();
        mgr.maintenance_tick();
        drop(mgr);
        let guard = wake.stop.lock().unwrap_or_else(|e| e.into_inner());
        let (guard, _) = wake
            .cv
            .wait_timeout_while(guard, tick, |stop| !*stop)
            .unwrap_or_else(|e| e.into_inner());
        if *guard {
            break;
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) fn spawn_worker_thread(
    worker_id: u32,
    inbox: crossbeam_channel::Receiver<NewConn>,
    conn_eventfd: RawFd,
    reply_bus: SharedTaskReplyBus,
    base: &ManagerBase,
    stop: Arc<AtomicBool>,
    stats: Arc<WorkerStats>,
    conn_ids: Arc<AtomicU64>,
) -> std::io::Result<thread::JoinHandle<()>> {
    spawn_worker_config(
        worker_id,
        make_worker_config(
            worker_id,
            inbox,
            conn_eventfd,
            reply_bus,
            base,
            stop,
            stats,
            conn_ids,
        ),
    )
}

#[allow(clippy::too_many_arguments)]
fn make_worker_config(
    worker_id: u32,
    inbox: crossbeam_channel::Receiver<NewConn>,
    conn_eventfd: RawFd,
    reply_bus: SharedTaskReplyBus,
    base: &ManagerBase,
    stop: Arc<AtomicBool>,
    stats: Arc<WorkerStats>,
    conn_ids: Arc<AtomicU64>,
) -> WorkerConfig {
    let shard_inboxes = (0..base.shard_manager.num_shards())
        .map(|s| base.shard_manager.task_inbox(s).clone())
        .collect();
    WorkerConfig {
        worker_id,
        inbox,
        conn_eventfd,
        shard_inboxes,
        reply_bus,
        default_db: base.default_db.clone(),
        default_table: base.default_table.clone(),
        protocol: base.protocol,
        limits: base.limits,
        auth_password: base.auth_password.clone(),
        db_view: base.shard_manager.db_view(),
        sql_shared: base.sql_shared.clone(),
        tls_config: base.tls_config.clone(),
        stop,
        stats,
        conn_ids,
    }
}

pub(crate) fn spawn_worker_config(
    worker_id: u32,
    cfg: WorkerConfig,
) -> std::io::Result<thread::JoinHandle<()>> {
    let coro = std::env::var("NEXUS_CORO_WORKER")
        .map(|v| v == "1")
        .unwrap_or(false);
    let base_name = if coro {
        "network-worker-coro"
    } else {
        "network-worker"
    };
    thread::Builder::new()
        .name(format!("{base_name}-{worker_id}"))
        .stack_size(4 * 1024 * 1024)
        .spawn(move || {
            if coro {
                super::super::worker_main_coro(cfg)
            } else {
                super::super::worker_main_epoll(cfg)
            }
        })
        .map_err(|e| std::io::Error::other(format!("spawn: {e}")))
}
