//! ShardManager: 多 shard 统一控制器.
//!
//! 详细设计见 crate 文档.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::Mutex as StdMutex;
use std::thread;

use storage::OpenOptions;

use crate::coordinator::{TwoPhaseCoordinator, TxnOp};
use crate::error::{ShardError, ShardResult};
use crate::reply::{PendingReply, block_on_v2};
use crate::request::{BatchOp, BatchResult, ShardId, ShardReply, ShardRequest, ShardResponse};
use crate::router::{ConfigRouter, Router};
use crate::shard_thread::shard_thread_main;

/// 异步 2PC 阶段用的 future 集合: `Pin<Box<dyn Future<Output = ShardResponse> + Send>>`.
///
/// 提取出来避免 `complex_type` clippy 警告, 让 `commit_futs` / `abort_futs` 等变量类型更清晰.
pub(crate) type BoxedShardFuture = Pin<Box<dyn Future<Output = ShardResponse> + Send>>;

/// `(shard_id, future)` 对: 用于 abort 阶段需要回填 shard_id.
pub(crate) type ShardFutEntry = (usize, BoxedShardFuture);

/// ShardManager 配置.
#[derive(Debug, Clone)]
pub struct ShardManagerOptions {
    /// shard 数.
    pub num_shards: usize,
    /// 基础 block 目录. 每 shard 独立 `{block_root}/shard_{N}/`.
    pub block_root: std::path::PathBuf,
    /// 创建 block_dir 如果不存在.
    pub create_if_missing: bool,
    /// IO 后端 (默认 StdFs).
    pub io_backend: storage::IoBackend,
    /// T18c: 进阶 IO 后端配置 (FD 池 / 注册缓冲区 / SQPOLL / O_DIRECT).
    pub io_config: storage::IoBackendConfig,
    /// chunk cache size per shard.
    pub chunk_cache_size: usize,
    /// reply bus 数量 (None = num_shards). 多协议 server 并存时
    /// 需要 >= 所有 server 的 worker 总数 (worker_id 空间不重叠).
    pub reply_bus_count: Option<usize>,
    /// ⭐ WAL (F60): 预写日志档位 (Off / Periodic 默认 / Strict).
    pub wal_mode: storage::wal::WalMode,
    /// Default immutable page size for new dbs/tables (4/8/16/32 KiB).
    pub page_size: u16,
}

/// 扫描结果: (物理 key, value) 对的列表 —— 各 shard 归并后的全局结果.
pub type ScanEntries = Vec<(Vec<u8>, Vec<u8>)>;

/// ⭐ 推理地基 P1: 集群级提交代际快照.
///
/// 逐 shard 记录代际, 用于判定「推理迭代期间集群视图是否变动」.
/// `epochs == None` 表示采集失败 (某 shard 无响应) —— 调用方必须把它当作
/// "视图不可信", 不能当作稳定.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClusterSnapshot {
    /// 各 shard 的提交代际 (按 shard id 顺序); None = 采集失败.
    pub epochs: Option<Vec<u64>>,
}

impl ClusterSnapshot {
    /// 采集是否成功.
    pub fn is_valid(&self) -> bool {
        self.epochs.is_some()
    }

    /// 判定 `self` (迭代开始时取的) 到 `later` (迭代结束时取的) 之间视图是否稳定.
    ///
    /// 稳定 = 两侧都有效, 且**每个 shard** 的代际都未变.
    /// 任一侧采集失败 → 视为不稳定 (不可信).
    pub fn is_stable_until(&self, later: &ClusterSnapshot) -> bool {
        match (&self.epochs, &later.epochs) {
            (Some(a), Some(b)) if a.len() == b.len() => a == b,
            _ => false,
        }
    }

    /// 相对 `later` 发生了变动的 shard id 列表 (诊断用; 采集失败返回 None).
    pub fn changed_shards(&self, later: &ClusterSnapshot) -> Option<Vec<usize>> {
        let (a, b) = (self.epochs.as_ref()?, later.epochs.as_ref()?);
        if a.len() != b.len() {
            return None;
        }
        Some(
            a.iter()
                .zip(b.iter())
                .enumerate()
                .filter(|(_, (x, y))| x != y)
                .map(|(i, _)| i)
                .collect(),
        )
    }
}

impl ShardManagerOptions {
    /// 构造默认配置.
    pub fn new(num_shards: usize, block_root: std::path::PathBuf) -> Self {
        Self {
            num_shards,
            block_root,
            create_if_missing: true,
            io_backend: storage::IoBackend::StdFs,
            io_config: storage::IoBackendConfig::default(),
            chunk_cache_size: 4,
            reply_bus_count: None,
            wal_mode: storage::wal::WalMode::default(),
            page_size: storage::TABLE_DEFAULT_PAGE_SIZE,
        }
    }
}

/// 单 shard 句柄: ShardManager 主线程持有 SharedInbox, shard 线程也持有同一个.
pub struct ShardHandle {
    pub id: ShardId,
    pub inbox: crate::inbox::SharedInbox,
    /// ⭐ 独立服务架构: task inbox (network → shard 直连).
    pub task_inbox: crate::task_inbox::SharedTaskInbox,
}

/// ShardManager: 多 shard 统一控制器.
///
/// **生命周期**:
/// 1. `ShardManager::open(opts)` 创建 N 个 shard 线程
/// 2. 用户调 `put/get/delete` (内部路由 + mpsc 发送)
/// 3. `ShardManager::close()` 发送 Shutdown 给所有 shard, 等 join
///
/// **2PC 协调**: create_db / create_table 走两阶段提交 (T14).
/// coordinator 状态机跟踪 prepare/commit/abort 阶段.
///
/// **T15 异步 API**: 同步 API 内部用 `PendingReply::new()` 拿 future + sender,
/// 然后 `block_on` 跑 (适合同步 caller). 异步 API (`put_async` 等) 直接返回
/// `ReplyFuture`, 不阻塞调用线程 (适合 Tokio/Axum 集成).
///
/// **T19 async network**: `enable_reply_bus()` 注入 `Arc<dyn ReplySink>` 后,
/// shard 端完成 Put/Get/Delete 时**同时**把结果写入 reply_bus (供 worker 异步路由).
/// 旧 `reply.send()` 调用保留, 同步 API 行为不变.
pub struct ShardManager {
    /// 所有 shard 的 sender (主线程持有, 用于发请求).
    shards: Vec<ShardHandle>,
    /// shard 线程 JoinHandle.
    threads: Vec<thread::JoinHandle<()>>,
    /// 路由策略.
    router: Arc<dyn Router>,
    /// num_shards (用于边界检查).
    num_shards: usize,
    /// Default page size used by `create_db` when none is specified.
    default_page_size: u16,
    /// ⭐ T14: 2PC 协调器.
    /// 用 `RefCell` 包装, 让 `&self` 方法也能访问 (单线程借用).
    coordinator: std::sync::Mutex<TwoPhaseCoordinator>,
    /// ⭐ T19: 网络层 reply sink (None = 旧行为, 仅 channel reply).
    /// ShardManager 和所有 shard 线程共享同一个 Arc<Mutex<...>>,
    /// enable_reply_bus 时写入, 各 shard 读出来 push_reply.
    reply_sink: Arc<StdMutex<Option<Arc<dyn ReplySink>>>>,
    /// ⭐ 独立服务架构: 所有 worker 的 reply bus 集合.
    pub reply_bus_set: Arc<crate::task_reply_bus::ReplyBusSet>,
    /// ⭐ D2 (分库): KV 数字 id ↔ db name 双向翻译视图 (resolver 内存镜像).
    db_view: Arc<DbDirView>,
    /// ⭐ 2026-10-17 (审计新 P1-18): shutdown 幂等标记 — close(self) 与
    /// shutdown(&self) 共用同一套停机握手, 重复调用不得重复发指令.
    shutdown_started: std::sync::atomic::AtomicBool,
}

/// ⭐ D2 (分库): KV 数字 id ↔ db name 双向翻译视图.
/// `DbNameResolver` (MetaPage 持久化, 各 shard 2PC 同序副本) 的内存镜像;
/// open 时从 shard 0 拉取, create_db 成功后全量刷新 (建库低频).
/// 协议层翻译用: RESP `SELECT n` 查 id→name, SQL 门面查 name→id/page_size.
#[derive(Default)]
pub struct DbDirView {
    inner: std::sync::RwLock<DbDirInner>,
}

#[derive(Default)]
struct DbDirInner {
    by_id: std::collections::HashMap<u32, (Arc<str>, u16)>,
    by_name: std::collections::HashMap<Arc<str>, u32>,
}

impl DbDirView {
    /// id → name (RESP SELECT n 翻译). Arc 克隆, 零拷贝.
    pub fn name_of(&self, id: u32) -> Option<Arc<str>> {
        self.inner
            .read()
            .expect("db_view lock")
            .by_id
            .get(&id)
            .map(|(name, _)| name.clone())
    }

    /// name → id (SQL 门面 / 管理面用).
    pub fn id_of(&self, name: &str) -> Option<u32> {
        self.inner
            .read()
            .expect("db_view lock")
            .by_name
            .get(name)
            .copied()
    }

    /// ⭐ F66: 全部 db 名 (information_schema.schemata / pg_namespace 合成).
    pub fn all_names(&self) -> Vec<Arc<str>> {
        self.inner
            .read()
            .expect("db_view lock")
            .by_id
            .values()
            .map(|(name, _)| name.clone())
            .collect()
    }

    /// 全部 db 名及持久化页大小 (information_schema.schemata 合成).
    pub fn all_with_page_size(&self) -> Vec<(Arc<str>, u16)> {
        self.inner
            .read()
            .expect("db_view lock")
            .by_id
            .values()
            .map(|(name, page_size)| (name.clone(), *page_size))
            .collect()
    }

    /// 当前库数 (测试/诊断).
    pub fn len(&self) -> usize {
        self.inner.read().expect("db_view lock").by_id.len()
    }

    /// 是否空 (clippy 配套).
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// 全量替换 (open 初始化 / create_db 后刷新).
    fn replace(&self, list: Vec<(u32, String, u16)>) {
        let mut inner = self.inner.write().expect("db_view lock");
        inner.by_id.clear();
        inner.by_name.clear();
        for (id, name, page_size) in list {
            let name: Arc<str> = Arc::from(name.as_str());
            inner.by_id.insert(id, (name.clone(), page_size));
            inner.by_name.insert(name, id);
        }
    }
}

/// ReplySink: shard 完成 KV op 后, 网络层用来接收路由回包的 sink.
///
/// **跨 crate**: `network::reply_bus::ReplyBusSender` 实现这个 trait.
/// shard 端只需克隆 `req_id` + shard_id + response 推入 sink.
pub trait ReplySink: Send + Sync + 'static {
    fn push_reply(&self, req_id: u64, shard_id: u32, resp: ShardResponse);
}

mod core;
mod ddl;
mod ddl_async;
mod kv;
mod lifecycle;
mod runtime;
mod task;

#[allow(unused_imports)]
pub(crate) use runtime::{BLOCK_ON_SPIN_ROUNDS, FlushDone, FlushDoneSlot, block_on_io};
