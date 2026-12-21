//! NetworkServer: 顶层组装 acceptor + WorkerManager + ShardManager.
//!
//! Worker 线程由 WorkerManager 统一管理: 支持固定池 (默认) 与按连接水位
//! 自动扩缩容; acceptor 从 manager 的 active 目录快照做自适应选路,
//! 新连接按 worker 负载分发. 缩容只回收无活跃连接的空闲 worker.

use std::net::{SocketAddr, TcpListener};
use std::os::fd::{IntoRawFd, RawFd};
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::thread;
use std::time::Duration;

use shard_manager::ShardManager;

use crate::acceptor::{AcceptorConfig, LbStrategy, NewConn};
use crate::protocol::KvLimits;
use crate::worker::{WorkerManager, WorkerManagerMetrics, WorkerScaleConfig};

pub use crate::worker::ProtocolKind;

pub struct NetworkServerConfig {
    pub listen_addr: SocketAddr,
    pub shard_manager: Arc<ShardManager>,
    pub worker_count: usize,
    pub default_db: String,
    pub default_table: String,
    /// 内部 worker inbox 容量. 默认 1024.
    pub inbox_capacity: usize,
    /// 本 server 所有连接的协议门面.
    pub protocol: ProtocolKind,
    /// KV 长度限制.
    pub limits: KvLimits,
    /// RESP AUTH 密码 (None = 不启用认证; Binary 协议忽略).
    pub auth_password: Option<String>,
    /// worker_id 起点 (多协议 server 并存/多池并存时隔开 reply_bus 空间).
    pub worker_id_base: u32,
    /// ⭐ ORM-B2: 进程级共享路由缓存 — 同一数据集群 (同 ShardManager) 的
    /// 全部 SQL 门面必须传同一个实例 (跨门面 INSERT/SELECT 一致性).
    pub sql_shared: std::sync::Arc<crate::worker::SqlSharedRoutes>,
    /// ⭐ F83: TLS 配置 (None = 明文; Some = SQL 门面支持 STARTTLS 升级).
    pub tls_config: Option<Arc<rustls::ServerConfig>>,
    /// ⭐ 解耦 (Phase 3/T3.1): 全局共享 worker 池. Some = 复用已建 worker 池
    /// (多端口/多协议 server 共享, 线程数 = 池大小, 不随 server 数膨胀);
    /// None = 本 server 自建 worker 池 (默认/向后兼容).
    pub shared_workers: Option<Arc<SharedWorkerPool>>,
}

/// ⭐ 全局共享 worker 池 (Phase 3/T3.1).
///
/// 由第一个 server (或 caller) 创建一次, 后续多协议 server 通过
/// NetworkServerConfig.shared_workers 复用同一批 worker. 每个 server 只
/// 拥有自己的 acceptor; worker 生命周期由本池的 WorkerManager 统一管理
/// (所有 server 停后 drop 时关闭并 join).
pub struct SharedWorkerPool {
    manager: Arc<WorkerManager>,
}

impl SharedWorkerPool {
    /// 创建固定池 (默认扩缩容关闭, worker 数 = worker_count).
    pub fn new(base: &NetworkServerConfig, base_worker_id: u32) -> std::io::Result<Arc<Self>> {
        Self::new_with_scale(base, base_worker_id, WorkerScaleConfig::default())
    }

    /// 创建共享池并按 scale 配置初始 min_workers / max_workers.
    pub fn new_with_scale(
        base: &NetworkServerConfig,
        base_worker_id: u32,
        scale: WorkerScaleConfig,
    ) -> std::io::Result<Arc<Self>> {
        let manager = WorkerManager::new(base, base_worker_id, scale)?;
        Ok(Arc::new(Self { manager }))
    }

    pub(crate) fn manager(&self) -> Arc<WorkerManager> {
        self.manager.clone()
    }

    /// 手动扩容 count 个 worker, 返回实际启动数量 (受 max_workers 限制).
    pub fn scale_up(&self, count: usize) -> std::io::Result<usize> {
        self.manager.scale_up(count)
    }

    /// 手动缩容一个空闲 worker (active_conns == 0 且高于 min_workers).
    pub fn scale_down_idle(&self) -> bool {
        self.manager.scale_down_idle()
    }

    /// 当前 active worker 数.
    pub fn worker_count(&self) -> usize {
        self.manager.worker_count()
    }

    /// Worker 指标快照 (含每 worker 连接数/回包积压/扩缩容计数).
    pub fn metrics(&self) -> WorkerManagerMetrics {
        self.manager.metrics()
    }
}

impl Drop for SharedWorkerPool {
    fn drop(&mut self) {
        self.manager.shutdown();
    }
}

pub struct NetworkServer {
    local_addr: SocketAddr,
    worker_manager: Arc<WorkerManager>,
    /// true = 本 server 拥有 worker 生命周期, shutdown 时停止并 join.
    owns_workers: bool,
    acceptor_handle: Option<thread::JoinHandle<()>>,
    acceptor_stop: Option<Arc<AtomicBool>>,
}

impl NetworkServer {
    pub fn start(config: NetworkServerConfig) -> std::io::Result<Self> {
        Self::start_with_scale(config, WorkerScaleConfig::default())
    }

    /// 启动 server; 自建 worker 池时应用给定扩缩容配置.
    ///
    /// 若 config.shared_workers 为 Some, worker 生命周期/扩缩容参数以
    /// SharedWorkerPool::new_with_scale 建池时提供的配置为准, 此处的 scale 仅
    /// 用于自建池 (shared_workers=None).
    pub fn start_with_scale(
        config: NetworkServerConfig,
        scale: WorkerScaleConfig,
    ) -> std::io::Result<Self> {
        let listen_addr = config.listen_addr;
        // 先绑定 listener, 避免 bind 失败时已经启动 worker 线程而泄漏.
        let listener = TcpListener::bind(listen_addr)?;
        let local_addr = listener.local_addr()?;

        let (worker_manager, owns_workers) = if let Some(shared) = &config.shared_workers {
            (shared.manager(), false)
        } else {
            let manager = WorkerManager::new(&config, config.worker_id_base, scale)?;
            (manager, true)
        };

        let lb_strategy = if worker_manager.adaptive_lb() {
            LbStrategy::LeastLoaded
        } else {
            LbStrategy::RoundRobin
        };
        let acceptor_cfg = AcceptorConfig {
            listen_addr: local_addr,
            workers: worker_manager.clone(),
            lb_strategy,
            protocol: config.protocol,
            default_db: std::sync::Arc::from(config.default_db.as_str()),
            default_table: std::sync::Arc::from(config.default_table.as_str()),
            limits: config.limits,
            auth_password: config.auth_password.clone(),
            tls_config: config.tls_config.clone(),
        };
        let acceptor_stop = Arc::new(AtomicBool::new(false));
        let acceptor_stop_clone = acceptor_stop.clone();
        let acceptor_handle = thread::Builder::new()
            .name("network-acceptor".to_string())
            .spawn(move || {
                if let Err(e) =
                    acceptor_run_with_listener(listener, acceptor_cfg, acceptor_stop_clone)
                {
                    nlog::error!("acceptor", "exited with error: {e}");
                }
            })
            .map_err(|e| std::io::Error::other(format!("spawn acceptor: {e}")))?;

        Ok(Self {
            local_addr,
            worker_manager,
            owns_workers,
            acceptor_handle: Some(acceptor_handle),
            acceptor_stop: Some(acceptor_stop),
        })
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    /// 当前 server 使用的 worker 管理器 (共享池或自建池).
    pub fn worker_manager(&self) -> Arc<WorkerManager> {
        self.worker_manager.clone()
    }

    /// Worker 指标快照.
    pub fn worker_metrics(&self) -> WorkerManagerMetrics {
        self.worker_manager.metrics()
    }

    /// 手动扩容当前 server 使用的 worker 池.
    pub fn scale_up_workers(&self, count: usize) -> std::io::Result<usize> {
        self.worker_manager.scale_up(count)
    }

    /// 手动缩容一个空闲 worker.
    pub fn scale_down_idle_worker(&self) -> bool {
        self.worker_manager.scale_down_idle()
    }

    pub fn shutdown(mut self) -> std::io::Result<()> {
        // 1. 先停 acceptor, 防止继续向 worker 投递新连接.
        if let Some(sig) = self.acceptor_stop.take() {
            sig.store(true, std::sync::atomic::Ordering::Release);
        }
        if let Some(h) = self.acceptor_handle.take() {
            let _ = h.join();
        }
        // 2. 仅自建池在本 server shutdown 时停止 worker; 共享池由 SharedWorkerPool
        //    统一管理, 最后一个引用 drop 时停止并 join.
        if self.owns_workers {
            self.worker_manager.shutdown();
        }
        Ok(())
    }
}

/// acceptor 但用传入的 listener (而不是自己 bind).
fn acceptor_run_with_listener(
    listener: TcpListener,
    config: AcceptorConfig,
    stop_signal: Arc<AtomicBool>,
) -> std::io::Result<()> {
    use std::sync::atomic::Ordering;

    listener.set_nonblocking(true)?;

    loop {
        if stop_signal.load(Ordering::Acquire) {
            nlog::info!("acceptor", "stop signaled");
            return Ok(());
        }

        let (stream, peer) = match listener.accept() {
            Ok(p) => p,
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                // 10ms 轮询 stop, 同时避免 busy spin.
                std::thread::sleep(Duration::from_millis(10));
                continue;
            }
            Err(e) => {
                if stop_signal.load(Ordering::Acquire) {
                    return Ok(());
                }
                nlog::error!("acceptor", "accept error: {e}");
                return Err(e);
            }
        };
        let fd: RawFd = stream.into_raw_fd();

        let new_conn = NewConn {
            fd,
            peer,
            protocol: config.protocol,
            default_db: config.default_db.clone(),
            default_table: config.default_table.clone(),
            limits: config.limits,
            auth_password: config.auth_password.clone(),
            tls_config: config.tls_config.clone(),
        };
        if config
            .workers
            .deliver_new_conn(config.lb_strategy, peer, new_conn, &stop_signal)
            .is_err()
        {
            let shutting_down =
                stop_signal.load(Ordering::Acquire) || config.workers.is_shutting_down();
            if shutting_down {
                return Ok(());
            }
            nlog::warn!(
                "acceptor",
                "worker dispatch failed for {peer}; dropping connection"
            );
        }
    }
}
