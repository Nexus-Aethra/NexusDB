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

mod accessors;
mod lifecycle;
mod runtime;
mod traits;

pub(crate) use runtime::spawn_worker_config;
