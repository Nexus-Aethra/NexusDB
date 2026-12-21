//! WorkerManager: 动态 worker 生命周期、目录与自适应扩缩容.
//!
//! 设计要点:
//! - 固定槽位上限 max_workers; 槽位按 worker_id 复用, 但每个新 worker
//!   generation 递增, 且连接 id 由共享原子分配器全局唯一, 因此旧 worker
//!   的迟到 shard 回包落到同一 reply bus 后不会误匹配新连接.
//! - 目录 (directory) 保存当前 Active worker 的句柄快照; acceptor 只读目录
//!   做选路, worker 内部状态和停止标志由槽位持有.
//! - worker eventfd 由 WorkerHandle 的 OwnedFd 持有; worker 线程只 borrow
//!   raw fd, 不再自己 close, 避免 stop/扩容竞态下 double-close 或写到复用 fd.
//! - 缩容只回收 active_conns == 0 的空闲 worker; 扩容只影响新连接 (连接
//!   绑定 worker, v1 不迁移已有连接).

use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};
use std::net::SocketAddr;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock, RwLock, Weak};
use std::thread;
use std::time::{Duration, Instant};

use crossbeam_channel::{Sender, TrySendError, bounded};
use shard_manager::{ShardManager, SharedTaskReplyBus};

use super::{ProtocolKind, SqlSharedRoutes, WorkerConfig};
use crate::acceptor::{LbStrategy, NewConn};
use crate::protocol::KvLimits;

/// 单调时钟基准 (毫秒), 用于 idle 时长/扩缩容窗口.
static MONO_EPOCH: OnceLock<Instant> = OnceLock::new();

pub(crate) fn now_ms() -> u64 {
    let base = *MONO_EPOCH.get_or_init(Instant::now);
    base.elapsed().as_millis() as u64
}

/// max_workers 硬上限 (防止配置错误导致槽位 Vec 巨量分配 / OS 线程耗尽).
pub const MAX_WORKERS_LIMIT: usize = 1024;

/// worker 配置槽位: 扩缩容参数. 所有字段可选, 默认关闭自动扩缩容.
#[derive(Debug, Clone)]
pub struct WorkerScaleConfig {
    /// 是否自动扩缩容. false 时 worker 数固定为 effective_min.
    pub auto: bool,
    /// 最小 worker 数; 0 = 使用 server.worker_count.
    pub min_workers: usize,
    /// 最大 worker 数; 0 = auto 时 min*4 (上限 1024), auto=false 时等于 min_workers.
    pub max_workers: usize,
    /// 每 worker 平均活跃连接达到该水位触发扩容.
    pub high_watermark: usize,
    /// 每 worker 平均活跃连接低于/等于该水位才允许缩容.
    pub low_watermark: usize,
    /// 每 worker 平均待回复队列达到该水位也视为高负载; 0 = 关闭该信号.
    pub pending_high_watermark: usize,
    /// 高负载需持续该时长才扩容.
    pub scale_up_window_ms: u64,
    /// 空闲 worker 持续该时长才缩容.
    pub scale_down_idle_ms: u64,
    /// 两次扩缩容之间的冷却时间.
    pub cooldown_ms: u64,
    /// supervisor 检查周期.
    pub tick_ms: u64,
    /// 新连接是否使用 least-loaded 自适应分发 (false = 保持轮询).
    pub adaptive_lb: bool,
}

impl Default for WorkerScaleConfig {
    fn default() -> Self {
        Self {
            auto: true,
            min_workers: 0,
            max_workers: 0,
            high_watermark: 64,
            low_watermark: 16,
            pending_high_watermark: 1024,
            scale_up_window_ms: 1000,
            scale_down_idle_ms: 30_000,
            cooldown_ms: 1000,
            tick_ms: 200,
            adaptive_lb: true,
        }
    }
}

impl WorkerScaleConfig {
    /// 有效最小 worker 数.
    pub fn effective_min(&self, fallback_workers: usize) -> usize {
        if self.min_workers == 0 {
            fallback_workers.max(1)
        } else {
            self.min_workers.max(1)
        }
    }

    /// 有效最大 worker 数.
    pub fn effective_max(&self, fallback_workers: usize) -> usize {
        let min = self.effective_min(fallback_workers);
        if self.max_workers == 0 {
            if self.auto {
                min.saturating_mul(4).max(min).min(MAX_WORKERS_LIMIT)
            } else {
                min
            }
        } else {
            self.max_workers.max(1)
        }
    }

    /// 校验配置. 返回可读错误信息.
    pub fn validate(&self, fallback_workers: usize) -> Result<(), String> {
        let min = self.effective_min(fallback_workers);
        let max = self.effective_max(fallback_workers);
        if min > MAX_WORKERS_LIMIT {
            return Err(format!(
                "worker_scale.min_workers ({min}) must be <= {MAX_WORKERS_LIMIT}"
            ));
        }
        if max < min {
            return Err(format!(
                "worker_scale.max_workers ({max}) must be >= min_workers ({min})"
            ));
        }
        if max > MAX_WORKERS_LIMIT {
            return Err(format!(
                "worker_scale.max_workers ({max}) must be <= {MAX_WORKERS_LIMIT}"
            ));
        }
        if self.tick_ms == 0 {
            return Err("worker_scale.tick_ms must be >= 1".to_string());
        }
        if self.high_watermark == 0 {
            return Err("worker_scale.high_watermark must be >= 1".to_string());
        }
        Ok(())
    }
}

/// worker 生命周期状态.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkerState {
    Starting,
    Active,
    Draining,
    Stopped,
}

/// 单个 worker 的运行时统计 (worker 线程写, manager/acceptor 读).
#[derive(Debug)]
pub struct WorkerStats {
    active_conns: AtomicUsize,
    accepted_total: AtomicU64,
    closed_total: AtomicU64,
    idle_since_ms: AtomicU64,
    last_heartbeat_ms: AtomicU64,
}

impl WorkerStats {
    fn new() -> Self {
        let now = now_ms();
        Self {
            active_conns: AtomicUsize::new(0),
            accepted_total: AtomicU64::new(0),
            closed_total: AtomicU64::new(0),
            idle_since_ms: AtomicU64::new(now),
            last_heartbeat_ms: AtomicU64::new(now),
        }
    }

    pub(crate) fn record_open(&self) {
        self.accepted_total.fetch_add(1, Ordering::Relaxed);
        let prev = self.active_conns.fetch_add(1, Ordering::AcqRel);
        if prev == 0 {
            self.idle_since_ms.store(0, Ordering::Release);
        }
        crate::metrics::WORKER_ACTIVE_CONNS.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn record_close(&self) {
        self.closed_total.fetch_add(1, Ordering::Relaxed);
        let prev = self.active_conns.fetch_sub(1, Ordering::AcqRel);
        if prev > 0 {
            if prev == 1 {
                self.idle_since_ms.store(now_ms(), Ordering::Release);
            }
            crate::metrics::WORKER_ACTIVE_CONNS.fetch_sub(1, Ordering::Relaxed);
        }
    }

    pub(crate) fn record_close_n(&self, n: usize) {
        for _ in 0..n {
            self.record_close();
        }
    }

    pub(crate) fn heartbeat(&self) {
        self.last_heartbeat_ms.store(now_ms(), Ordering::Relaxed);
    }

    pub fn active_conns(&self) -> usize {
        self.active_conns.load(Ordering::Acquire)
    }

    pub fn accepted_total(&self) -> u64 {
        self.accepted_total.load(Ordering::Relaxed)
    }

    pub fn closed_total(&self) -> u64 {
        self.closed_total.load(Ordering::Relaxed)
    }

    pub fn idle_since_ms(&self) -> u64 {
        self.idle_since_ms.load(Ordering::Acquire)
    }

    pub fn last_heartbeat_ms(&self) -> u64 {
        self.last_heartbeat_ms.load(Ordering::Relaxed)
    }
}

/// 单 worker 指标快照.
#[derive(Debug, Clone)]
pub struct WorkerSnapshot {
    pub worker_id: u32,
    pub state: WorkerState,
    pub generation: u64,
    pub active_conns: usize,
    pub accepted_total: u64,
    pub closed_total: u64,
    pub pending_replies: usize,
    pub reply_full_waits: u64,
    pub idle_ms: u64,
}

/// WorkerManager 全局指标快照.
#[derive(Debug, Clone)]
pub struct WorkerManagerMetrics {
    pub auto: bool,
    pub min_workers: usize,
    pub max_workers: usize,
    pub active_workers: usize,
    pub draining_workers: usize,
    pub total_conns: usize,
    pub total_accepted: u64,
    pub total_closed: u64,
    pub pending_replies: usize,
    pub reply_full_waits: u64,
    pub scale_ups: u64,
    pub scale_downs: u64,
    pub worker_deaths: u64,
    pub last_scale_ms: Option<u64>,
    pub workers: Vec<WorkerSnapshot>,
}

struct WorkerChannel {
    sender: Sender<NewConn>,
    wakeup: OwnedFd,
}

impl WorkerChannel {
    fn notify(&self) {
        let val: u64 = 1;
        unsafe {
            libc::write(
                self.wakeup.as_raw_fd(),
                &val as *const u64 as *const libc::c_void,
                8,
            );
        }
    }
}

struct WorkerHandle {
    worker_id: u32,
    generation: u64,
    channel: WorkerChannel,
    stop: Arc<AtomicBool>,
    stats: Arc<WorkerStats>,
    reply_bus: SharedTaskReplyBus,
}

struct ManagerBase {
    shard_manager: Arc<ShardManager>,
    default_db: String,
    default_table: String,
    protocol: ProtocolKind,
    limits: KvLimits,
    auth_password: Option<String>,
    sql_shared: Arc<SqlSharedRoutes>,
    tls_config: Option<Arc<rustls::ServerConfig>>,
    inbox_capacity: usize,
}

struct WorkerSlot {
    worker_id: u32,
    generation: u64,
    state: WorkerState,
    handle: Option<Arc<WorkerHandle>>,
    join: Option<thread::JoinHandle<()>>,
    stats: Option<Arc<WorkerStats>>,
    reply_bus: Option<SharedTaskReplyBus>,
}

struct ManagerInner {
    slots: Vec<WorkerSlot>,
    scale_ups: u64,
    scale_downs: u64,
    worker_deaths: u64,
    last_scale_at_ms: Option<u64>,
    scale_up_since_ms: Option<u64>,
    prev_full_waits: u64,
}

struct SupervisorWake {
    stop: Mutex<bool>,
    cv: Condvar,
}

/// WorkerManager: 管理一个有界槽位集合上的 worker 生老病死.
pub struct WorkerManager {
    min_workers: usize,
    max_workers: usize,
    scale: WorkerScaleConfig,
    base: ManagerBase,
    inner: Mutex<ManagerInner>,
    directory: RwLock<Vec<Arc<WorkerHandle>>>,
    rr: AtomicUsize,
    next_conn_id: Arc<AtomicU64>,
    shutdown: AtomicBool,
    wake: Arc<SupervisorWake>,
    supervisor: Mutex<Option<thread::JoinHandle<()>>>,
}

impl WorkerManager {
    pub(crate) fn new(
        config: &crate::server::NetworkServerConfig,
        base_worker_id: u32,
        scale: WorkerScaleConfig,
    ) -> std::io::Result<Arc<Self>> {
        scale
            .validate(config.worker_count)
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidInput, e))?;
        let min_workers = scale.effective_min(config.worker_count);
        let max_workers = scale.effective_max(config.worker_count);
        if base_worker_id
            .checked_add(u32::try_from(max_workers.saturating_sub(1)).unwrap_or(u32::MAX))
            .is_none()
        {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "worker_id_base + max_workers overflows u32",
            ));
        }
        let base = ManagerBase {
            shard_manager: config.shard_manager.clone(),
            default_db: config.default_db.clone(),
            default_table: config.default_table.clone(),
            protocol: config.protocol,
            limits: config.limits,
            auth_password: config.auth_password.clone(),
            sql_shared: config.sql_shared.clone(),
            tls_config: config.tls_config.clone(),
            inbox_capacity: config.inbox_capacity.max(64),
        };
        let mut slots = Vec::with_capacity(max_workers);
        for i in 0..max_workers {
            slots.push(WorkerSlot {
                worker_id: base_worker_id + i as u32,
                generation: 0,
                state: WorkerState::Stopped,
                handle: None,
                join: None,
                stats: None,
                reply_bus: None,
            });
        }
        let manager = Arc::new(Self {
            min_workers,
            max_workers,
            scale,
            base,
            inner: Mutex::new(ManagerInner {
                slots,
                scale_ups: 0,
                scale_downs: 0,
                worker_deaths: 0,
                last_scale_at_ms: None,
                scale_up_since_ms: None,
                prev_full_waits: 0,
            }),
            directory: RwLock::new(Vec::new()),
            rr: AtomicUsize::new(0),
            next_conn_id: Arc::new(AtomicU64::new(0)),
            shutdown: AtomicBool::new(false),
            wake: Arc::new(SupervisorWake {
                stop: Mutex::new(false),
                cv: Condvar::new(),
            }),
            supervisor: Mutex::new(None),
        });
        crate::metrics::WORKER_MIN_WORKERS.store(min_workers as u64, Ordering::Relaxed);
        crate::metrics::WORKER_MAX_WORKERS.store(max_workers as u64, Ordering::Relaxed);
        for _ in 0..min_workers {
            match manager.start_worker() {
                Ok(Some(_)) => {}
                Ok(None) => break,
                Err(e) => {
                    manager.shutdown();
                    return Err(e);
                }
            }
        }
        let weak = Arc::downgrade(&manager);
        let wake = manager.wake.clone();
        let sup = thread::Builder::new()
            .name("worker-scaler".to_string())
            .spawn(move || supervisor_loop(weak, wake))
            .map_err(|e| std::io::Error::other(format!("spawn worker-scaler: {e}")))?;
        *manager.supervisor.lock().unwrap_or_else(|e| e.into_inner()) = Some(sup);
        Ok(manager)
    }

    fn tick_duration(&self) -> Duration {
        Duration::from_millis(self.scale.tick_ms.max(1))
    }

    fn retain_directory(&self, keep: impl Fn(&Arc<WorkerHandle>) -> bool) {
        let mut dir = self.directory.write().unwrap_or_else(|e| e.into_inner());
        dir.retain(keep);
    }

    fn snapshot_directory(&self) -> Vec<Arc<WorkerHandle>> {
        self.directory
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    /// 启动一个 worker (受 max_workers/空闲槽位限制).
    fn start_worker(&self) -> std::io::Result<Option<u32>> {
        if self.shutdown.load(Ordering::Acquire) {
            return Ok(None);
        }
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if self.shutdown.load(Ordering::Acquire) {
            return Ok(None);
        }
        self.reap_finished_locked(&mut inner);
        let Some(idx) = inner
            .slots
            .iter()
            .position(|s| s.state == WorkerState::Stopped && s.join.is_none())
        else {
            return Ok(None);
        };
        let worker_id = inner.slots[idx].worker_id;
        let generation = inner.slots[idx].generation + 1;
        let (tx, rx) = bounded::<NewConn>(self.base.inbox_capacity.max(64));
        let efd = unsafe { libc::eventfd(0, libc::EFD_CLOEXEC | libc::EFD_NONBLOCK) };
        if efd < 0 {
            return Err(std::io::Error::last_os_error());
        }
        let wakeup = unsafe { OwnedFd::from_raw_fd(efd) };
        let stop = Arc::new(AtomicBool::new(false));
        let stats = Arc::new(WorkerStats::new());
        let reply_bus = self.base.shard_manager.reply_bus_set.get_arc(worker_id);
        let join = spawn_worker_thread(
            worker_id,
            rx,
            efd,
            reply_bus.clone(),
            &self.base,
            stop.clone(),
            stats.clone(),
            self.next_conn_id.clone(),
        )?;
        // 槽位复用: 清掉上一代残余回包并恢复接收.
        reply_bus.activate();
        let handle = Arc::new(WorkerHandle {
            worker_id,
            generation,
            channel: WorkerChannel { sender: tx, wakeup },
            stop,
            stats: stats.clone(),
            reply_bus: reply_bus.clone(),
        });
        let slot = &mut inner.slots[idx];
        slot.state = WorkerState::Active;
        slot.generation = generation;
        slot.handle = Some(handle.clone());
        slot.join = Some(join);
        slot.stats = Some(stats);
        slot.reply_bus = Some(reply_bus);
        {
            let mut dir = self.directory.write().unwrap_or_else(|e| e.into_inner());
            dir.push(handle);
            dir.sort_by_key(|h| h.worker_id);
        }
        crate::metrics::WORKER_COUNT.fetch_add(1, Ordering::Relaxed);
        nlog::info!("worker", "started worker-{worker_id} (gen {generation})");
        Ok(Some(worker_id))
    }

    /// 回收已退出/异常的 worker 槽位 (要求调用方持有 inner 锁).
    fn reap_finished_locked(&self, inner: &mut ManagerInner) {
        for slot in inner.slots.iter_mut() {
            let finished = slot.join.as_ref().is_some_and(|j| j.is_finished());
            if !finished {
                continue;
            }
            let was_active = slot.state == WorkerState::Active;
            let was_running = slot.state != WorkerState::Stopped;
            let worker_id = slot.worker_id;
            let generation = slot.generation;
            self.retain_directory(|h| !(h.worker_id == worker_id && h.generation == generation));
            if let Some(join) = slot.join.take() {
                let joined = join.join();
                if joined.is_err() {
                    nlog::error!("worker", "worker-{worker_id} thread panicked");
                }
            }
            if was_active {
                inner.worker_deaths += 1;
                nlog::warn!(
                    "worker",
                    "worker-{worker_id} exited unexpectedly; supervisor will restore min workers"
                );
            }
            if let Some(bus) = slot.reply_bus.take() {
                bus.retire();
            }
            slot.handle = None;
            slot.stats = None;
            slot.state = WorkerState::Stopped;
            if was_running {
                crate::metrics::WORKER_COUNT.fetch_sub(1, Ordering::Relaxed);
            }
        }
    }

    fn mark_channel_dead(&self, worker_id: u32, generation: u64) {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(idx) = inner.slots.iter().position(|s| {
            s.worker_id == worker_id && s.generation == generation && s.state == WorkerState::Active
        }) {
            inner.slots[idx].state = WorkerState::Draining;
            self.retain_directory(|h| !(h.worker_id == worker_id && h.generation == generation));
            if let Some(bus) = inner.slots[idx].reply_bus.clone() {
                bus.retire();
            }
            nlog::warn!(
                "worker",
                "worker-{worker_id} channel closed unexpectedly; draining for reap"
            );
        }
    }

    /// 扩容 count 个 worker, 返回实际启动数.
    pub fn scale_up(&self, count: usize) -> std::io::Result<usize> {
        let mut started = 0usize;
        for _ in 0..count {
            match self.start_worker()? {
                Some(_) => started += 1,
                None => break,
            }
        }
        if started > 0 {
            let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            inner.scale_ups += started as u64;
            inner.last_scale_at_ms = Some(now_ms());
            crate::metrics::WORKER_SCALE_UPS.fetch_add(started as u64, Ordering::Relaxed);
            let active = inner
                .slots
                .iter()
                .filter(|s| s.state == WorkerState::Active)
                .count();
            nlog::info!(
                "worker",
                "scaled up {started} worker(s); active={active}/{}",
                self.max_workers
            );
        }
        Ok(started)
    }

    /// 缩容一个空闲 worker (active_conns == 0 且当前 active > min_workers).
    pub fn scale_down_idle(&self) -> bool {
        let now = now_ms();
        self.scale_down_idle_with_min_age(now, 0)
    }

    fn scale_down_idle_with_min_age(&self, now: u64, min_idle_ms: u64) -> bool {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if self.shutdown.load(Ordering::Acquire) {
            return false;
        }
        self.reap_finished_locked(&mut inner);
        let active_count = inner
            .slots
            .iter()
            .filter(|s| s.state == WorkerState::Active)
            .count();
        if active_count <= self.min_workers {
            return false;
        }
        let Some(idx) = inner.slots.iter().enumerate().rev().find_map(|(i, slot)| {
            if slot.state != WorkerState::Active {
                return None;
            }
            let stats = slot.stats.as_ref()?;
            if stats.active_conns() != 0 {
                return None;
            }
            if min_idle_ms > 0 && now.saturating_sub(stats.idle_since_ms()) < min_idle_ms {
                return None;
            }
            Some(i)
        }) else {
            return false;
        };
        let worker_id = inner.slots[idx].worker_id;
        let generation = inner.slots[idx].generation;
        inner.slots[idx].state = WorkerState::Draining;
        let handle_opt = inner.slots[idx].handle.clone();
        if let Some(handle) = &handle_opt {
            // 先置 stop 再摘目录, 缩小 acceptor 向正在停止的 worker 投递新连接的窗口.
            handle.stop.store(true, Ordering::Release);
        }
        self.retain_directory(|h| !(h.worker_id == worker_id && h.generation == generation));
        if let Some(handle) = handle_opt {
            handle.channel.notify();
        }
        if let Some(join) = inner.slots[idx].join.take()
            && join.join().is_err()
        {
            nlog::warn!("worker", "worker-{worker_id} panicked during scale down");
        }
        let reply_bus = inner.slots[idx].reply_bus.take();
        if let Some(bus) = reply_bus {
            // worker 已退出: 退休 reply bus, 迟到 shard 回包直接丢弃不再阻塞 shard 线程.
            bus.retire();
        }
        let slot = &mut inner.slots[idx];
        slot.state = WorkerState::Stopped;
        slot.handle = None;
        slot.stats = None;
        inner.scale_downs += 1;
        inner.last_scale_at_ms = Some(now_ms());
        crate::metrics::WORKER_SCALE_DOWNS.fetch_add(1, Ordering::Relaxed);
        crate::metrics::WORKER_COUNT.fetch_sub(1, Ordering::Relaxed);
        let active = inner
            .slots
            .iter()
            .filter(|s| s.state == WorkerState::Active)
            .count();
        nlog::info!(
            "worker",
            "stopped idle worker-{worker_id}; active={active}/{}",
            self.max_workers
        );
        true
    }

    /// 配置的最大 worker 槽位数.
    pub fn max_workers(&self) -> usize {
        self.max_workers
    }

    /// 配置的最小 worker 数.
    pub fn min_workers(&self) -> usize {
        self.min_workers
    }

    /// 新连接是否使用 least-loaded 自适应分发.
    pub fn adaptive_lb(&self) -> bool {
        self.scale.adaptive_lb
    }

    /// 当前 active worker 数量.
    pub fn worker_count(&self) -> usize {
        self.directory
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .len()
    }

    pub fn is_shutting_down(&self) -> bool {
        self.shutdown.load(Ordering::Acquire)
    }

    /// 向目录中的 active worker 分发新连接. 失败时内部 drop NewConn 关闭 fd.
    pub(crate) fn deliver_new_conn(
        &self,
        lb: LbStrategy,
        peer: SocketAddr,
        new_conn: NewConn,
        stop: &AtomicBool,
    ) -> Result<(), ()> {
        let mut pending = Some(new_conn);
        let mut attempts = 0u32;
        loop {
            if stop.load(Ordering::Acquire) || self.is_shutting_down() {
                drop(pending.take());
                return Err(());
            }
            let handles = self.snapshot_directory();
            if handles.is_empty() {
                attempts += 1;
                if attempts >= 100 {
                    drop(pending.take());
                    return Err(());
                }
                thread::sleep(Duration::from_millis(1));
                continue;
            }
            let n = handles.len();
            let start = self.rr.fetch_add(1, Ordering::Relaxed) % n;
            let start = match lb {
                LbStrategy::RoundRobin | LbStrategy::LeastLoaded => start,
                LbStrategy::Random => {
                    let mut h = DefaultHasher::new();
                    peer.hash(&mut h);
                    (h.finish() as usize) % n
                }
                LbStrategy::Sticky => {
                    let mut h = DefaultHasher::new();
                    peer.ip().hash(&mut h);
                    (h.finish() as usize) % n
                }
            };
            let mut order: Vec<usize> = (0..n).collect();
            if lb == LbStrategy::LeastLoaded {
                order.sort_by_key(|&i| (handles[i].stats.active_conns(), (i + n - start) % n));
            } else {
                order.rotate_left(start);
            }
            let mut conn = pending.take().expect("pending new conn");
            for i in order {
                let handle = &handles[i];
                if handle.stop.load(Ordering::Acquire) {
                    continue;
                }
                match handle.channel.sender.try_send(conn) {
                    Ok(()) => {
                        handle.channel.notify();
                        return Ok(());
                    }
                    Err(TrySendError::Full(c)) => {
                        conn = c;
                    }
                    Err(TrySendError::Disconnected(c)) => {
                        conn = c;
                        self.mark_channel_dead(handle.worker_id, handle.generation);
                    }
                }
            }
            pending = Some(conn);
            attempts += 1;
            if attempts >= 100 {
                drop(pending.take());
                return Err(());
            }
            thread::sleep(Duration::from_millis(1));
        }
    }

    /// 指标快照.
    pub fn metrics(&self) -> WorkerManagerMetrics {
        let now = now_ms();
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let mut workers = Vec::new();
        let scale_ups = inner.scale_ups;
        let scale_downs = inner.scale_downs;
        let worker_deaths = inner.worker_deaths;
        for slot in &inner.slots {
            if !matches!(slot.state, WorkerState::Active | WorkerState::Draining) {
                continue;
            }
            let (Some(stats), Some(handle)) = (&slot.stats, &slot.handle) else {
                continue;
            };
            let active = stats.active_conns();
            let idle_ms = if active == 0 {
                now.saturating_sub(stats.idle_since_ms())
            } else {
                0
            };
            workers.push(WorkerSnapshot {
                worker_id: slot.worker_id,
                state: slot.state,
                generation: slot.generation,
                active_conns: active,
                accepted_total: stats.accepted_total(),
                closed_total: stats.closed_total(),
                pending_replies: handle.reply_bus.len(),
                reply_full_waits: handle.reply_bus.full_waits(),
                idle_ms,
            });
        }
        let active_workers = workers
            .iter()
            .filter(|w| w.state == WorkerState::Active)
            .count();
        let draining_workers = workers
            .iter()
            .filter(|w| w.state == WorkerState::Draining)
            .count();
        let total_conns = workers.iter().map(|w| w.active_conns).sum();
        let total_accepted = workers.iter().map(|w| w.accepted_total).sum();
        let total_closed = workers.iter().map(|w| w.closed_total).sum();
        let pending_replies = workers.iter().map(|w| w.pending_replies).sum();
        let reply_full_waits = workers.iter().map(|w| w.reply_full_waits).sum();
        WorkerManagerMetrics {
            auto: self.scale.auto,
            min_workers: self.min_workers,
            max_workers: self.max_workers,
            active_workers,
            draining_workers,
            total_conns,
            total_accepted,
            total_closed,
            pending_replies,
            reply_full_waits,
            scale_ups,
            scale_downs,
            worker_deaths,
            last_scale_ms: inner.last_scale_at_ms,
            workers,
        }
    }

    fn maintenance_tick(&self) {
        if self.shutdown.load(Ordering::Acquire) {
            return;
        }
        loop {
            if self.shutdown.load(Ordering::Acquire) {
                break;
            }
            let active = {
                let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
                self.reap_finished_locked(&mut inner);
                inner
                    .slots
                    .iter()
                    .filter(|s| s.state == WorkerState::Active)
                    .count()
            };
            if active >= self.min_workers {
                break;
            }
            match self.start_worker() {
                Ok(Some(_)) => {}
                Ok(None) => break,
                Err(e) => {
                    nlog::error!("worker", "restore min workers failed: {e}");
                    break;
                }
            }
        }
        if self.scale.auto && !self.shutdown.load(Ordering::Acquire) {
            self.auto_scale_tick();
        }
    }

    fn auto_scale_tick(&self) {
        let now = now_ms();
        let handles = self.snapshot_directory();
        let active_count = handles.len();
        if active_count == 0 {
            return;
        }
        let mut total_conns = 0usize;
        let mut pending = 0usize;
        let mut full_waits = 0u64;
        for h in &handles {
            total_conns += h.stats.active_conns();
            pending += h.reply_bus.len();
            full_waits += h.reply_bus.full_waits();
        }
        let avg_high = total_conns >= self.scale.high_watermark.saturating_mul(active_count);
        let pending_high = self.scale.pending_high_watermark > 0
            && pending
                >= self
                    .scale
                    .pending_high_watermark
                    .saturating_mul(active_count);
        let (full_wait_delta, cooldown_ok) = {
            let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            let delta = full_waits.saturating_sub(inner.prev_full_waits);
            inner.prev_full_waits = full_waits;
            let cooldown_ok = inner
                .last_scale_at_ms
                .is_none_or(|t| now.saturating_sub(t) >= self.scale.cooldown_ms);
            (delta, cooldown_ok)
        };
        let high = avg_high || pending_high || full_wait_delta > 0;
        let mut do_up = false;
        {
            let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            if high && active_count < self.max_workers {
                let since = *inner.scale_up_since_ms.get_or_insert(now);
                if now.saturating_sub(since) >= self.scale.scale_up_window_ms && cooldown_ok {
                    inner.scale_up_since_ms = None;
                    do_up = true;
                }
            } else {
                inner.scale_up_since_ms = None;
            }
        }
        if do_up {
            match self.scale_up(1) {
                Ok(n) if n > 0 => return,
                Ok(_) => {}
                Err(e) => nlog::error!("worker", "auto scale up failed: {e}"),
            }
        }
        let low = total_conns <= self.scale.low_watermark.saturating_mul(active_count);
        if cooldown_ok
            && active_count > self.min_workers
            && low
            && self.scale_down_idle_with_min_age(now, self.scale.scale_down_idle_ms)
        {
            nlog::info!("worker", "auto scaled down idle worker");
        }
    }

    /// 停止所有 worker 并 join (幂等).
    pub fn shutdown(&self) {
        self.shutdown.store(true, Ordering::Release);
        {
            let mut stop = self.wake.stop.lock().unwrap_or_else(|e| e.into_inner());
            *stop = true;
            self.wake.cv.notify_all();
        }
        if let Some(sup) = self
            .supervisor
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
        {
            let _ = sup.join();
        }
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        for slot in inner.slots.iter() {
            if let Some(handle) = &slot.handle {
                handle.stop.store(true, Ordering::Release);
            }
        }
        self.directory
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .clear();
        for slot in inner.slots.iter() {
            if let Some(handle) = &slot.handle {
                handle.channel.notify();
            }
        }
        for slot in inner.slots.iter_mut() {
            if let Some(join) = slot.join.take() {
                let _ = join.join();
            }
            if let Some(bus) = slot.reply_bus.take() {
                bus.retire();
            }
            let was_running = slot.state != WorkerState::Stopped;
            slot.state = WorkerState::Stopped;
            slot.handle = None;
            slot.stats = None;
            if was_running {
                crate::metrics::WORKER_COUNT.fetch_sub(1, Ordering::Relaxed);
            }
        }
    }
}

impl Drop for WorkerManager {
    fn drop(&mut self) {
        self.shutdown();
    }
}

impl std::fmt::Debug for WorkerManager {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WorkerManager")
            .field("min_workers", &self.min_workers)
            .field("max_workers", &self.max_workers)
            .field("active_workers", &self.worker_count())
            .field("auto", &self.scale.auto)
            .finish()
    }
}

fn supervisor_loop(weak: Weak<WorkerManager>, wake: Arc<SupervisorWake>) {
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
fn spawn_worker_thread(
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
                super::worker_main_coro(cfg)
            } else {
                super::worker_main_epoll(cfg)
            }
        })
        .map_err(|e| std::io::Error::other(format!("spawn: {e}")))
}
