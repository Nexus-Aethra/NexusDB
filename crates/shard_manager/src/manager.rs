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

impl ShardManager {
    /// 创建 N 个 shard 线程, 每个 NEW Scheduler + StorageEngine.
    pub fn open(opts: ShardManagerOptions) -> ShardResult<Self> {
        let num_shards = opts.num_shards;
        assert!(num_shards > 0, "num_shards must be > 0");

        // ⭐ 推理地基 P0: 路由身份守卫.
        //
        // 路由是纯函数, 不落盘. 若数据目录已用另一套 (policy / domain_depth /
        // num_shards) 写过数据, 换配置会让旧行留在原 shard 而新路由指向别处 ——
        // 表现为"数据还在但查不到". 这里在拉起任何 shard 线程之前显式拒绝,
        // 不静默降级.
        let routing = crate::router::active_routing();
        // open 时锁定生效配置: 若调用方之后尝试改成不同路由, 必须显式失败,
        // 否则 manager 保留旧 router 而 worker 读新全局配置, 会再次写读分叉.
        crate::router::set_active_routing(routing).map_err(ShardError::StorageError)?;
        crate::route_guard::guard_route_identity(
            &opts.block_root,
            crate::route_guard::RouteIdentity::new(routing, num_shards),
            opts.create_if_missing,
        )
        .map_err(|e| ShardError::StorageError(e.to_string()))?;

        // 共享路由表 (不可变, 多线程读 OK)
        let router: Arc<dyn Router> = Arc::new(ConfigRouter::new(routing, num_shards));

        let mut shards = Vec::with_capacity(num_shards);
        let mut threads = Vec::with_capacity(num_shards);

        // ⭐ T19: 共享 reply_sink (Arc<Mutex<Option<...>>>) 给所有 shard 用.
        let reply_sink_arc = Arc::new(StdMutex::new(None));

        // ⭐ 独立服务架构: 创建 reply bus set (默认 num_shards 个 worker bus)
        let reply_bus_set = Arc::new(crate::task_reply_bus::ReplyBusSet::new(
            opts.reply_bus_count.unwrap_or(num_shards).max(1),
        ));

        for shard_id in 0..num_shards {
            // 每 shard 独立 block_dir
            let shard_block_dir = opts.block_root.join(format!("shard_{shard_id}"));
            let storage_opts = OpenOptions {
                block_root: shard_block_dir,
                block_dir: None,
                db_name: Some("default".to_string()),
                shard_id: shard_id as u32,
                create_if_missing: opts.create_if_missing,
                chunk_cache_size: opts.chunk_cache_size,
                io_backend: opts.io_backend,
                io_config: opts.io_config,
                wal_mode: opts.wal_mode,
            };

            // ⭐ T20: ShardInbox 替代 mpsc channel
            let inbox = crate::inbox::new_shared_inbox();
            let task_inbox = crate::task_inbox::new_shared_task_inbox();
            shards.push(ShardHandle {
                id: shard_id,
                inbox: inbox.clone(),
                task_inbox: task_inbox.clone(),
            });

            // ⭐ 4MB 栈
            let router = router.clone();
            let reply_sink_clone = reply_sink_arc.clone();
            let reply_bus_clone = reply_bus_set.clone();
            let page_size = opts.page_size;
            let join = thread::Builder::new()
                .name(format!("shard-{shard_id}"))
                .stack_size(4 * 1024 * 1024)
                .spawn(move || {
                    shard_thread_main(
                        shard_id,
                        storage_opts,
                        page_size,
                        router,
                        inbox,
                        task_inbox,
                        reply_sink_clone,
                        reply_bus_clone,
                    )
                })
                .map_err(ShardError::Io)?;
            threads.push(join);
        }

        let mgr = Self {
            shards,
            threads,
            router,
            num_shards,
            default_page_size: opts.page_size,
            coordinator: std::sync::Mutex::new(TwoPhaseCoordinator::new()),
            reply_sink: reply_sink_arc,
            reply_bus_set,
            db_view: Arc::new(DbDirView::default()),
            shutdown_started: std::sync::atomic::AtomicBool::new(false),
        };
        // ⭐ D2 (分库): 从 shard 0 (resolver SoT 副本) 初始化 id↔name 视图
        mgr.refresh_db_view();
        Ok(mgr)
    }

    /// ⭐ D2 (分库): 从 shard 0 拉 (id, name, page_size) 全表刷新翻译视图.
    fn refresh_db_view(&self) {
        let (tx, fut) = PendingReply::new();
        self.shards[0]
            .inbox
            .push_spin(ShardRequest::ListDbsWithPageSize { reply: tx });
        if let Ok(ShardReply::DbListWithPageSize(list)) = block_on_v2(fut) {
            self.db_view.replace(list);
        }
    }

    /// ⭐ D2 (分库): 协议层翻译视图 (Arc 共享, worker 只读).
    pub fn db_view(&self) -> Arc<DbDirView> {
        self.db_view.clone()
    }

    /// num_shards.
    pub fn num_shards(&self) -> usize {
        self.num_shards
    }

    /// ⭐ T19: 注册网络层 reply sink.
    ///
    /// 调用后, 所有 Put/Get/Delete op 完成时会同时 push 一份到 sink
    /// (req_id > 0 时). 同步/异步 API 行为不变, 旧 reply 仍然走.
    pub fn enable_reply_bus(&self, sink: Arc<dyn ReplySink>) {
        *self.reply_sink.lock().expect("reply_sink lock") = Some(sink);
    }

    /// 测试用: 读取 reply_sink 当前快照.
    #[doc(hidden)]
    pub fn _peek_reply_sink(&self) -> Option<Arc<dyn ReplySink>> {
        self.reply_sink.lock().expect("reply_sink lock").clone()
    }

    /// 路由: 给定 (db, table, key) 决定去哪个 shard.
    pub fn route(&self, db: &str, table: &str, key: &[u8]) -> ShardId {
        self.router.route(db, table, key)
    }

    /// Routes one batch op and enforces the single-scope affinity contract for
    /// vector search on every public BatchOp entry point.
    fn route_batch_op(&self, op: &BatchOp) -> Result<ShardId, String> {
        if let BatchOp::VecSearch { scope, prefix, .. } = op {
            if scope.is_empty() || scope.contains(':') {
                return Err("ERR_INVALID_SCOPE".into());
            }
            let expected_prefix = format!("vec:{scope}:");
            if prefix.as_slice() != expected_prefix.as_bytes() {
                return Err("ERR_VECSEARCH_SINGLE_SCOPE".into());
            }
            let routing = crate::router::active_routing();
            if routing.policy != crate::router::RoutingPolicy::Affinity
                || routing.domain_depth != 2
                || routing.separator != b':'
            {
                return Err("ERR_VECSEARCH_REQUIRES_AFFINITY".into());
            }
            let mut domain = b"vec:".to_vec();
            domain.extend_from_slice(scope.as_bytes());
            let mut probe = domain.clone();
            probe.extend_from_slice(b":probe");
            if routing.domain_of(&probe) != domain.as_slice() {
                return Err("ERR_VECSEARCH_REQUIRES_AFFINITY".into());
            }
        }
        let vector_scope = match op {
            BatchOp::PutVec { scope, .. }
            | BatchOp::GetVec { scope, .. }
            | BatchOp::DeleteVec { scope, .. } => Some(scope),
            _ => None,
        };
        if let Some(scope) = vector_scope
            && (scope.is_empty() || scope.contains(':'))
        {
            return Err("ERR_INVALID_SCOPE".into());
        }
        let (db, table, key) = op.locator();
        Ok(self.route_db_table_key(db, table, key.as_ref()))
    }

    // =================================================================
    // 公共 API: 同步阻塞 (内部用 block_on_v2 跑 ReplyFuture)
    // =================================================================

    /// Put: 路由到目标 shard, 同步等 reply.
    ///
    /// **注意**: 同步 API 会阻塞调用线程; 异步 caller 请用 `put_async`.
    ///
    /// `req_id` 默认 0, 表示旧行为 (仅 channel reply). 网络层传 `> 0` 让 shard
    /// 同时 push 一份到 reply_bus.
    pub fn put(
        &self,
        db: &str,
        table: &str,
        key: &[u8],
        val: &[u8],
        req_id: u64,
    ) -> ShardResult<()> {
        let shard_id = self.route_db_table_key(db, table, key);
        let (tx, fut) = PendingReply::new();
        self.shards[shard_id].inbox.push_spin(ShardRequest::Put {
            db: db.to_string(),
            table: table.to_string(),
            key: key.to_vec(),
            val: val.to_vec(),
            req_id,
            reply: tx,
        });
        let response = block_on_v2(fut);
        match response {
            Ok(ShardReply::PutOk) => Ok(()),
            Ok(other) => Err(ShardError::StorageError(format!(
                "unexpected reply: {other:?}"
            ))),
            Err(kind) => Err(ShardError::from_kind(kind)),
        }
    }

    /// Get.
    pub fn get(
        &self,
        db: &str,
        table: &str,
        key: &[u8],
        req_id: u64,
    ) -> ShardResult<Option<Vec<u8>>> {
        let shard_id = self.route_db_table_key(db, table, key);
        let (tx, fut) = PendingReply::new();
        self.shards[shard_id].inbox.push_spin(ShardRequest::Get {
            db: db.to_string(),
            table: table.to_string(),
            key: key.to_vec(),
            req_id,
            reply: tx,
        });
        let response = block_on_v2(fut);
        match response {
            Ok(ShardReply::GetValue(v)) => Ok(v),
            Ok(other) => Err(ShardError::StorageError(format!(
                "unexpected reply: {other:?}"
            ))),
            Err(kind) => Err(ShardError::from_kind(kind)),
        }
    }

    /// Delete.
    pub fn delete(&self, db: &str, table: &str, key: &[u8], req_id: u64) -> ShardResult<bool> {
        let shard_id = self.route_db_table_key(db, table, key);
        let (tx, fut) = PendingReply::new();
        self.shards[shard_id].inbox.push_spin(ShardRequest::Delete {
            db: db.to_string(),
            table: table.to_string(),
            key: key.to_vec(),
            req_id,
            reply: tx,
        });
        let response = block_on_v2(fut);
        match response {
            Ok(ShardReply::DeleteExisted(b)) => Ok(b),
            Ok(other) => Err(ShardError::StorageError(format!(
                "unexpected reply: {other:?}"
            ))),
            Err(kind) => Err(ShardError::from_kind(kind)),
        }
    }

    // =================================================================
    // ⭐ Batch API: 批量操作, 按 shard 分组后每 shard 一次往返
    // =================================================================

    /// 批量 Put: 按 shard 分组, 每 shard 一次往返.
    pub fn batch_put(
        &self,
        db: &str,
        table: &str,
        entries: &[(&[u8], &[u8])],
    ) -> Vec<ShardResult<()>> {
        let ops: Vec<BatchOp> = entries
            .iter()
            .map(|(k, v)| BatchOp::Put {
                db: std::sync::Arc::from(db),
                table: std::sync::Arc::from(table),
                key: k.to_vec(),
                val: v.to_vec(),
            })
            .collect();
        let results = self.batch_ops_inner(&ops);
        results
            .into_iter()
            .map(|r| match r {
                BatchResult::PutOk => Ok(()),
                BatchResult::Error(e) => Err(ShardError::StorageError(e)),
                _ => Err(ShardError::StorageError("unexpected batch result".into())),
            })
            .collect()
    }

    /// 批量 Get: 按 shard 分组, 每 shard 一次往返.
    pub fn batch_get(
        &self,
        db: &str,
        table: &str,
        keys: &[&[u8]],
    ) -> Vec<ShardResult<Option<Vec<u8>>>> {
        let ops: Vec<BatchOp> = keys
            .iter()
            .map(|k| BatchOp::Get {
                db: std::sync::Arc::from(db),
                table: std::sync::Arc::from(table),
                key: k.to_vec(),
            })
            .collect();
        let results = self.batch_ops_inner(&ops);
        results
            .into_iter()
            .map(|r| match r {
                BatchResult::GetValue(v) => Ok(v),
                BatchResult::Error(e) => Err(ShardError::StorageError(e)),
                _ => Err(ShardError::StorageError("unexpected batch result".into())),
            })
            .collect()
    }

    /// 通用批量操作: 混合 put/get/delete 按 shard 分组.
    pub fn batch_ops(&self, ops: &[BatchOp]) -> Vec<BatchResult> {
        self.batch_ops_inner(ops)
    }

    /// ⭐ Q5 (SQL 索引): 设置表 schema — 顺序广播全 shard (控制面低频,
    /// 幂等可重试; 本轮不走 2PC, 失败即返错由 caller 重试).
    pub fn set_table_schema(
        &self,
        db: &str,
        table: &str,
        schema: &storage::schema::TableSchema,
    ) -> ShardResult<()> {
        let bytes = schema.encode();
        for shard in &self.shards {
            let (tx, fut) = PendingReply::new();
            shard.inbox.push_spin(ShardRequest::SetSchema {
                db: db.to_string(),
                table: table.to_string(),
                bytes: bytes.clone(),
                reply: tx,
            });
            block_on_v2(fut).map_err(ShardError::from_kind)?;
        }
        Ok(())
    }

    /// ⭐ Q5 (SQL 索引): 索引扫描 — 广播全 shard (本地索引 + shard 内回表,
    /// 禁止两跳), 聚合后按 (索引值, pk) 归并为全局序, `limit` 截断 (0 = 不限).
    /// 返回 `(索引原值, pk, row_bytes)`; 任一 shard 报错即整体报错.
    #[allow(clippy::too_many_arguments)]
    pub fn index_scan(
        &self,
        db: &str,
        table: &str,
        iid: u32,
        lo: Option<storage::row::ColValue>,
        hi: Option<storage::row::ColValue>,
        limit: u32,
        with_rows: bool,
    ) -> Result<Vec<storage::sql_rows::IndexEntry>, String> {
        // 每 shard 一份 IndexScan (limit 下推: 每 shard 本地 limit 条已足够全局 top-limit)
        let mut futures = Vec::with_capacity(self.num_shards);
        for shard in &self.shards {
            let (tx, fut) = PendingReply::new();
            let op = BatchOp::IndexScan {
                db: std::sync::Arc::from(db),
                table: std::sync::Arc::from(table),
                iid,
                lo: lo.clone(),
                hi: hi.clone(),
                limit,
                with_rows,
            };
            shard.inbox.push_spin(ShardRequest::Batch {
                ops: vec![op],
                req_id: 0,
                reply: tx,
            });
            futures.push(fut);
        }
        // 聚合: 各 shard 已按 (val, pk) 升序, k 路合并简化为 concat + 排序
        // (shard 数小, N log N 足够; 大结果集时可换真 k 路归并)
        let mut merged: Vec<(Vec<u8>, Vec<u8>, Vec<u8>)> = Vec::new();
        for fut in futures {
            match block_on_v2(fut) {
                Ok(ShardReply::BatchResults(mut rs)) => match rs.pop() {
                    Some(BatchResult::Rows(rows)) => merged.extend(rows),
                    Some(BatchResult::Error(e)) => return Err(e),
                    _ => return Err("unexpected index scan result".to_string()),
                },
                Ok(_) => return Err("unexpected reply".to_string()),
                Err(kind) => return Err(format!("{kind:?}")),
            }
        }
        merged.sort_by(|a, b| (&a.0, &a.1).cmp(&(&b.0, &b.1)));
        if limit > 0 {
            merged.truncate(limit as usize);
        }
        Ok(merged)
    }

    /// ⭐ Phase Scan: 列出表内 String user keys (跨 shard 归并, 升序).
    ///
    /// **范围闭开 `[start, end)`** (BTree 字节序):
    /// - `start` 空 = 从头; 非空 = 从 `start` 之后第一个 key 开始 (`start` 本身可能命中).
    /// - `end` 空 = 一直扫到表尾; 非空 = 命中 `end` 即停 (exclusive).
    /// - `prefix` 空 = 不做前缀过滤; 非空 = user_key 字节序以此开头.
    /// - 三者独立, 可任意组合 (e.g. `start=b, end=d, prefix=` 拿 b..d 全部).
    /// - `limit` = 0: 不限; > 0: 全局至多 `limit` 条.
    /// - 任一 shard 报错即整体报错.
    pub fn scan(
        &self,
        db: &str,
        table: &str,
        start: &[u8],
        end: &[u8],
        prefix: &[u8],
        limit: u32,
    ) -> Result<Vec<Vec<u8>>, String> {
        let v = self.scan_with_values(db, table, start, end, prefix, limit)?;
        Ok(v.into_iter().map(|(k, _)| k).collect())
    }

    /// ⭐ Phase Scan: 同 `scan`, 但同时返回每个 key 的 stored value (含 type tag).
    /// 调用方按 `value_num::is_known_tag` + tag 常量解释, 未知 tag 时降级为 raw bytes.
    ///
    /// **重要**: `value` 是 stored bytes (含 type tag), 解释时先看首字节:
    /// - `TAG_RAW` (0x01) → 后续 bytes 即 payload
    /// - `TAG_I64` (0x02) + 长度 9 → 后 8B LE
    /// - `TAG_F64` (0x03) + 长度 9 → 后 8B LE
    /// - `TAG_F32` (0x06) + 长度 5 → 后 4B LE
    /// - 其它 tag: 跳过首字节, payload 为 `value[1..]`
    pub fn scan_with_values(
        &self,
        db: &str,
        table: &str,
        start: &[u8],
        end: &[u8],
        prefix: &[u8],
        limit: u32,
    ) -> Result<ScanEntries, String> {
        // 每 shard 单独一份 ScanKeys (各自 limit 下推, 归并后全局截断).
        let mut futures = Vec::with_capacity(self.num_shards);
        for shard in &self.shards {
            let (tx, fut) = PendingReply::new();
            let op = BatchOp::ScanKeys {
                db: std::sync::Arc::from(db),
                table: std::sync::Arc::from(table),
                start: start.to_vec(),
                end: end.to_vec(),
                prefix: prefix.to_vec(),
                limit,
                with_values: true,
            };
            shard.inbox.push_spin(ShardRequest::Batch {
                ops: vec![op],
                req_id: 0,
                reply: tx,
            });
            futures.push(fut);
        }
        // 各 shard 局部有序, 跨 shard concat + sortby = 全局升序 (shard 数小, 足够便宜).
        // 同 key 可能在路由变更时被两个 shard 同时持有 — 用 HashSet 去重 (罕见; 简单可靠).
        let mut merged: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
        let mut seen: std::collections::HashSet<Vec<u8>> = std::collections::HashSet::new();
        for fut in futures {
            match block_on_v2(fut) {
                Ok(ShardReply::BatchResults(mut rs)) => match rs.pop() {
                    Some(BatchResult::KeysWithValues(mut pairs)) => {
                        for (k, v) in pairs.drain(..) {
                            if seen.insert(k.clone()) {
                                merged.push((k, v));
                            }
                        }
                    }
                    Some(BatchResult::Error(e)) => return Err(e),
                    _ => return Err("unexpected scan result".to_string()),
                },
                Ok(_) => return Err("unexpected reply".to_string()),
                Err(kind) => return Err(format!("{kind:?}")),
            }
        }
        merged.sort_by(|a, b| a.0.cmp(&b.0));
        if limit > 0 {
            merged.truncate(limit as usize);
        }
        Ok(merged)
    }

    /// 内部实现: 按 shard 分组 → 每 shard 一次 push + block_on → 重组结果.
    fn batch_ops_inner(&self, ops: &[BatchOp]) -> Vec<BatchResult> {
        if ops.is_empty() {
            return Vec::new();
        }

        let mut results: Vec<BatchResult> = (0..ops.len())
            .map(|_| BatchResult::Error("pending".into()))
            .collect();
        // 1. 按 shard 分组, 记录原始索引
        let mut shard_groups: Vec<Vec<(usize, BatchOp)>> = vec![Vec::new(); self.num_shards];
        for (i, op) in ops.iter().enumerate() {
            let shard_id = match self.route_batch_op(op) {
                Ok(shard_id) => shard_id,
                Err(error) => {
                    results[i] = BatchResult::Error(error);
                    continue;
                }
            };
            shard_groups[shard_id].push((i, op.clone()));
        }

        // 2. 每个非空 shard 组: 发送 Batch 请求, 收集 future
        let mut futures: Vec<(usize, Vec<usize>, _)> = Vec::new(); // (shard_id, orig_indices, fut)
        for (shard_id, group) in shard_groups.into_iter().enumerate() {
            if group.is_empty() {
                continue;
            }
            let orig_indices: Vec<usize> = group.iter().map(|(i, _)| *i).collect();
            let batch_ops: Vec<BatchOp> = group.into_iter().map(|(_, op)| op).collect();
            let (tx, fut) = PendingReply::new();
            self.shards[shard_id].inbox.push_spin(ShardRequest::Batch {
                ops: batch_ops,
                req_id: 0,
                reply: tx,
            });
            futures.push((shard_id, orig_indices, fut));
        }

        // 3. 等待所有 shard 回复, 按原始索引重组结果
        for (_shard_id, orig_indices, fut) in futures {
            let response = block_on_v2(fut);
            match response {
                Ok(ShardReply::BatchResults(batch_results)) => {
                    for (idx, result) in orig_indices.into_iter().zip(batch_results) {
                        results[idx] = result;
                    }
                }
                Ok(_) => {
                    for idx in orig_indices {
                        results[idx] = BatchResult::Error("unexpected reply".into());
                    }
                }
                Err(kind) => {
                    let err_msg = format!("{kind:?}");
                    for idx in orig_indices {
                        results[idx] = BatchResult::Error(err_msg.clone());
                    }
                }
            }
        }
        results
    }

    // =================================================================
    // ⭐ 独立服务架构: Task 直接提交 API
    // =================================================================

    /// 直接提交 tasks 到 shard (模拟 network worker 的行为).
    /// `caller_id` 用于选择 reply bus (不同 caller 必须用不同 id, 否则结果会混).
    pub fn submit_tasks(&self, ops: &[BatchOp], caller_id: u32) -> Vec<BatchResult> {
        use crate::request::ShardTask;

        if ops.is_empty() {
            return Vec::new();
        }

        let worker_id = caller_id;
        let conn_id = caller_id as u64;

        let mut results: Vec<BatchResult> = (0..ops.len())
            .map(|_| BatchResult::Error("pending".into()))
            .collect();
        // 1. 按 shard 分组 push
        let mut expected_count = 0usize;
        for (i, op) in ops.iter().enumerate() {
            let shard_id = match self.route_batch_op(op) {
                Ok(shard_id) => shard_id,
                Err(error) => {
                    results[i] = BatchResult::Error(error);
                    continue;
                }
            };
            self.shards[shard_id].task_inbox.push_spin(ShardTask {
                conn_id,
                req_id: i as u64,
                worker_id,
                group: 0,
                op: op.clone(),
            });
            expected_count += 1;
        }

        // 2. spin-poll reply bus 直到收齐所有结果
        let bus = self.reply_bus_set.get(worker_id);
        let mut received = 0usize;
        while received < expected_count {
            let batch = bus.try_drain();
            for r in batch {
                if r.req_id < ops.len() as u64 {
                    results[r.req_id as usize] = r.result;
                    received += 1;
                }
            }
            if received < expected_count {
                std::hint::spin_loop();
            }
        }
        results
    }

    // =================================================================
    // ⭐ 推理地基 P1: 集群级稳定读视图
    // =================================================================

    /// 采集集群级提交代际快照.
    ///
    /// 广播 `CommitEpoch` 到每个 shard, 取各 shard 代际的**逐 shard 明细**与
    /// 集群令牌. 推理在集群视图上迭代时:
    /// 1. 开始前取一次 `ClusterSnapshot`
    /// 2. 迭代结束后再取一次, 用 `ClusterSnapshot::is_stable_until` 判定是否稳定
    ///
    /// **为什么取逐 shard 明细而不是单个全局数**: 各 shard 代际独立推进,
    /// 只记最大值无法判断"某个 shard 在迭代期间是否变过". 逐 shard 明细
    /// 才能精确定位是哪一片数据变了.
    pub fn cluster_snapshot(&self) -> ClusterSnapshot {
        let results = self.broadcast_batch(BatchOp::CommitEpoch);
        let mut epochs = Vec::with_capacity(results.len());
        for r in results {
            match r {
                BatchResult::CommitEpochValue(v) => epochs.push(v),
                // 任一 shard 失败都不能静默降级为"稳定" —— 那会让推理在
                // 未知视图上产出不可复现的结论. 用 None 标记该片不可用.
                _ => return ClusterSnapshot { epochs: None },
            }
        }
        ClusterSnapshot {
            epochs: Some(epochs),
        }
    }

    /// Broadcast one batch operation to every shard and return results in
    /// shard order. Used by the headless SQL executor for schema/table scans.
    pub fn broadcast_batch(&self, op: BatchOp) -> Vec<BatchResult> {
        let mut futures = Vec::with_capacity(self.shards.len());
        for shard in &self.shards {
            let (reply, future) = PendingReply::new();
            shard.inbox.push_spin(ShardRequest::Batch {
                ops: vec![op.clone()],
                req_id: 0,
                reply,
            });
            futures.push(future);
        }
        let mut out = Vec::new();
        for future in futures {
            match block_on_v2(future) {
                Ok(ShardReply::BatchResults(mut results)) => out.append(&mut results),
                Ok(_) => out.push(BatchResult::Error("unexpected broadcast reply".into())),
                Err(kind) => out.push(BatchResult::Error(format!("{kind:?}"))),
            }
        }
        out
    }

    /// Async variant of [`Self::broadcast_batch`].
    pub async fn broadcast_batch_async(&self, op: BatchOp) -> Vec<BatchResult> {
        let mut futures = Vec::with_capacity(self.shards.len());
        for shard in &self.shards {
            let (reply, future) = PendingReply::new();
            shard.inbox.push_spin(ShardRequest::Batch {
                ops: vec![op.clone()],
                req_id: 0,
                reply,
            });
            futures.push(future);
        }
        let mut out = Vec::new();
        for future in futures {
            match future.await {
                Ok(ShardReply::BatchResults(mut results)) => out.append(&mut results),
                Ok(_) => out.push(BatchResult::Error("unexpected broadcast reply".into())),
                Err(kind) => out.push(BatchResult::Error(format!("{kind:?}"))),
            }
        }
        out
    }

    /// 获取指定 shard 的 task inbox (供网络层直接 push).
    pub fn task_inbox(&self, shard_id: usize) -> &crate::task_inbox::SharedTaskInbox {
        &self.shards[shard_id].task_inbox
    }

    // =================================================================
    // ⭐ T15: 异步 API (不阻塞调用线程)
    // =================================================================

    /// 异步 Put: 返回 ReplyFuture, caller await 它 (Tokio/Axum 友好).
    pub fn put_async(
        &self,
        db: &str,
        table: &str,
        key: &[u8],
        val: &[u8],
        req_id: u64,
    ) -> ShardResult<impl Future<Output = ShardResult<()>>> {
        let shard_id = self.route_db_table_key(db, table, key);
        let (tx, fut) = PendingReply::new();
        self.shards[shard_id].inbox.push_spin(ShardRequest::Put {
            db: db.to_string(),
            table: table.to_string(),
            key: key.to_vec(),
            val: val.to_vec(),
            req_id,
            reply: tx,
        });
        Ok(async move {
            match fut.await {
                Ok(ShardReply::PutOk) => Ok(()),
                Ok(other) => Err(ShardError::StorageError(format!(
                    "unexpected reply: {other:?}"
                ))),
                Err(kind) => Err(ShardError::from_kind(kind)),
            }
        })
    }

    /// 异步 Get: 返回 ReplyFuture.
    pub fn get_async(
        &self,
        db: &str,
        table: &str,
        key: &[u8],
        req_id: u64,
    ) -> ShardResult<impl Future<Output = ShardResult<Option<Vec<u8>>>>> {
        let shard_id = self.route_db_table_key(db, table, key);
        let (tx, fut) = PendingReply::new();
        self.shards[shard_id].inbox.push_spin(ShardRequest::Get {
            db: db.to_string(),
            table: table.to_string(),
            key: key.to_vec(),
            req_id,
            reply: tx,
        });
        Ok(async move {
            match fut.await {
                Ok(ShardReply::GetValue(v)) => Ok(v),
                Ok(other) => Err(ShardError::StorageError(format!(
                    "unexpected reply: {other:?}"
                ))),
                Err(kind) => Err(ShardError::from_kind(kind)),
            }
        })
    }

    /// 异步 Delete: 返回 ReplyFuture.
    pub fn delete_async(
        &self,
        db: &str,
        table: &str,
        key: &[u8],
        req_id: u64,
    ) -> ShardResult<impl Future<Output = ShardResult<bool>>> {
        let shard_id = self.route_db_table_key(db, table, key);
        let (tx, fut) = PendingReply::new();
        self.shards[shard_id].inbox.push_spin(ShardRequest::Delete {
            db: db.to_string(),
            table: table.to_string(),
            key: key.to_vec(),
            req_id,
            reply: tx,
        });
        Ok(async move {
            match fut.await {
                Ok(ShardReply::DeleteExisted(b)) => Ok(b),
                Ok(other) => Err(ShardError::StorageError(format!(
                    "unexpected reply: {other:?}"
                ))),
                Err(kind) => Err(ShardError::from_kind(kind)),
            }
        })
    }

    /// ⭐ Phase Scan (async): 同 `scan` 但非阻塞.
    ///
    /// 跨 shard 走 fan-out + 并发 await + 归并排序. 任一 shard 报错即整体报错
    /// (第一个错误返错, 其余 reply 被丢弃; 不阻塞业务后续操作).
    pub async fn scan_async(
        &self,
        db: &str,
        table: &str,
        start: &[u8],
        end: &[u8],
        prefix: &[u8],
        limit: u32,
    ) -> Result<Vec<Vec<u8>>, String> {
        let v = self
            .scan_with_values_async(db, table, start, end, prefix, limit)
            .await?;
        Ok(v.into_iter().map(|(k, _)| k).collect())
    }

    /// ⭐ Phase Scan (async): 同 `scan_with_values` 但非阻塞.
    pub async fn scan_with_values_async(
        &self,
        db: &str,
        table: &str,
        start: &[u8],
        end: &[u8],
        prefix: &[u8],
        limit: u32,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, String> {
        use std::sync::Arc;
        // 每 shard 一份 ScanKeys, 并发 push, 并发 await.
        let mut futures = Vec::with_capacity(self.num_shards);
        for shard in &self.shards {
            let (tx, fut) = PendingReply::new();
            let op = BatchOp::ScanKeys {
                db: Arc::from(db),
                table: Arc::from(table),
                start: start.to_vec(),
                end: end.to_vec(),
                prefix: prefix.to_vec(),
                limit,
                with_values: true,
            };
            shard.inbox.push_spin(ShardRequest::Batch {
                ops: vec![op],
                req_id: 0,
                reply: tx,
            });
            futures.push(fut);
        }
        // 并发 await 所有 shard.
        let mut merged: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
        let mut seen: std::collections::HashSet<Vec<u8>> = std::collections::HashSet::new();
        for fut in futures {
            match fut.await {
                Ok(ShardReply::BatchResults(mut rs)) => match rs.pop() {
                    Some(BatchResult::KeysWithValues(mut pairs)) => {
                        for (k, v) in pairs.drain(..) {
                            if seen.insert(k.clone()) {
                                merged.push((k, v));
                            }
                        }
                    }
                    Some(BatchResult::Error(e)) => return Err(e),
                    _ => return Err("unexpected scan result".to_string()),
                },
                Ok(other) => {
                    return Err(format!("unexpected reply: {other:?}"));
                }
                Err(kind) => return Err(format!("{kind:?}")),
            }
        }
        merged.sort_by(|a, b| a.0.cmp(&b.0));
        if limit > 0 {
            merged.truncate(limit as usize);
        }
        Ok(merged)
    }

    /// ⭐ Batch (async): 同 `batch_ops` 但非阻塞 — 每个 op 单独路由 + 并发 await.
    ///
    /// 返回 `Vec<BatchResult>` 顺序与输入 `ops` 一致. 任一 op 报错, 该位置是
    /// `BatchResult::Error`, 其它位置仍正常返回 (不像 `scan_async` 整批返错;
    /// 单 op 隔离, 与 `batch_ops` 同步行为一致).
    pub async fn batch_ops_async(&self, ops: Vec<BatchOp>) -> Vec<BatchResult> {
        if ops.is_empty() {
            return Vec::new();
        }
        let mut results: Vec<BatchResult> = (0..ops.len())
            .map(|_| BatchResult::Error("pending".into()))
            .collect();
        // 按 shard 分组, 同时记录 (shard_id, orig_index) 重组回输入序.
        let mut grouped: Vec<Vec<(usize, BatchOp)>> = vec![Vec::new(); self.num_shards];
        for (i, op) in ops.iter().enumerate() {
            let shard_id = match self.route_batch_op(op) {
                Ok(shard_id) => shard_id,
                Err(error) => {
                    results[i] = BatchResult::Error(error);
                    continue;
                }
            };
            grouped[shard_id].push((i, op.clone()));
        }
        // 准备 per-shard 异步 reply — push 后等所有回复合并.
        let mut shard_futures: Vec<(Vec<usize>, _)> = Vec::new();
        for (shard_id, group) in grouped.into_iter().enumerate() {
            if group.is_empty() {
                continue;
            }
            let (tx, fut) = PendingReply::new();
            let batch_ops: Vec<BatchOp> = group.iter().map(|(_, op)| op.clone()).collect();
            let orig_indices: Vec<usize> = group.iter().map(|(i, _)| *i).collect();
            self.shards[shard_id].inbox.push_spin(ShardRequest::Batch {
                ops: batch_ops,
                req_id: 0,
                reply: tx,
            });
            shard_futures.push((orig_indices, fut));
        }
        // 并发 await — 每个 shard 一次 Batch 回复含该 shard 内全部 op 的 results,
        // 按 orig_indices 顺序还原到原数组.
        for (orig_indices, fut) in shard_futures {
            match fut.await {
                Ok(ShardReply::BatchResults(rs)) => {
                    // rs 顺序与 push 时的 ops 顺序一致, 也就是 group 顺序.
                    for (slot, result) in orig_indices.iter().zip(rs) {
                        results[*slot] = result;
                    }
                }
                Ok(other) => {
                    let err = BatchResult::Error(format!("unexpected reply: {other:?}"));
                    for slot in orig_indices {
                        results[slot] = err.clone();
                    }
                }
                Err(kind) => {
                    let err = BatchResult::Error(format!("{kind:?}"));
                    for slot in orig_indices {
                        results[slot] = err.clone();
                    }
                }
            }
        }
        results
    }

    // =================================================================
    // ⭐ T14: 2PC 跨 shard 协调
    // =================================================================

    /// **2PC**: 创建 db (跨所有 shard), using the manager default page size.
    pub fn create_db(&self, db: &str) -> ShardResult<()> {
        self.create_db_with_page_size(db, self.default_page_size)
    }

    /// **2PC**: 创建 db with an explicit immutable page size.
    pub fn create_db_with_page_size(&self, db: &str, page_size: u16) -> ShardResult<()> {
        if !storage::SUPPORTED_PAGE_SIZES.contains(&page_size) {
            return Err(ShardError::StorageError(format!(
                "unsupported page size: {page_size}"
            )));
        }
        let num_shards = self.num_shards;
        if num_shards == 0 {
            return Ok(());
        }

        // 1. 开始 2PC 事务
        let txn_id = self
            .coordinator
            .lock()
            .unwrap()
            .begin_txn(TxnOp::CreateDb(db.to_string()), num_shards);

        // 2. Prepare 阶段: 向所有 shard 发送 PrepareCreateDb
        let mut results: Vec<ShardResponse> = Vec::with_capacity(num_shards);
        for shard in self.shards.iter().take(num_shards) {
            let (tx, fut) = PendingReply::new();
            let req = ShardRequest::PrepareCreateDb {
                db: db.to_string(),
                page_size,
                txn_id,
                reply: tx,
            };
            shard.inbox.push_spin(req);
            results.push(block_on_v2(fut));
        }

        // 3. 处理所有 shard 的 Prepare 回复
        let mut all_ok = true;
        let mut first_error: Option<(usize, String)> = None;
        for (i, result) in results.iter().enumerate() {
            match result {
                Ok(ShardReply::PrepareOk) => {
                    self.coordinator.lock().unwrap().on_prepare_ack(txn_id, i);
                }
                Ok(other) => {
                    self.coordinator.lock().unwrap().on_prepare_fail(txn_id, i);
                    all_ok = false;
                    if first_error.is_none() {
                        first_error = Some((i, format!("unexpected reply: {other:?}")));
                    }
                }
                Err(kind) => {
                    self.coordinator.lock().unwrap().on_prepare_fail(txn_id, i);
                    all_ok = false;
                    if first_error.is_none() {
                        first_error = Some((i, format!("{kind:?}")));
                    }
                }
            }
        }

        // 4. 决定 Commit 或 Abort
        if all_ok {
            // ⭐ 2026-10-17 (审计新 P1-13): Commit 失败必须显式报错 —
            // 旧实现 `if block_on_v2(fut).is_ok()` 吞掉失败后仍返回 Ok,
            // 客户端以为建库成功, 实际可能只有部分 shard 提交 (不一致状态).
            let mut commit_failed: Option<(usize, String)> = None;
            for (i, shard) in self.shards.iter().take(num_shards).enumerate() {
                let (tx, fut) = PendingReply::new();
                let req = ShardRequest::CommitCreateDb {
                    db: db.to_string(),
                    txn_id,
                    reply: tx,
                };
                shard.inbox.push_spin(req);
                match block_on_v2(fut) {
                    Ok(_) => {
                        self.coordinator.lock().unwrap().on_commit_ack(txn_id, i);
                    }
                    Err(kind) => {
                        if commit_failed.is_none() {
                            commit_failed = Some((i, format!("{kind:?}")));
                        }
                    }
                }
            }
            match commit_failed {
                // 全部提交成功 → 刷新视图 (失败时不刷: db 处于不一致状态)
                None => {
                    self.refresh_db_view();
                    Ok(())
                }
                Some((shard_id, reason)) => Err(ShardError::CommitFailed {
                    op: format!("create_db({db})"),
                    shard_id,
                    reason,
                }),
            }
        } else {
            let (err_shard, err_reason) = first_error.unwrap_or((0, "unknown".into()));
            for (i, result) in results.iter().enumerate() {
                let is_prepare_ok = matches!(result, Ok(ShardReply::PrepareOk));
                if is_prepare_ok {
                    let (tx, fut) = PendingReply::new();
                    let req = ShardRequest::AbortCreateDb {
                        db: db.to_string(),
                        txn_id,
                        reply: tx,
                    };
                    self.shards[i].inbox.push_spin(req);
                    if block_on_v2(fut).is_ok() {
                        self.coordinator.lock().unwrap().on_abort_ack(txn_id, i);
                    }
                }
            }
            Err(ShardError::PrepareFailed {
                op: format!("create_db({db})"),
                shard_id: err_shard,
                reason: err_reason,
            })
        }
    }

    /// **2PC**: 创建表 (跨所有 shard), 固定使用 segment_v2.
    pub fn create_table(&self, db: &str, table: &str) -> ShardResult<u64> {
        self.create_table_inner(db, table, None, None)
    }

    /// **2PC**: 创建指定页大小的表, 固定使用 segment_v2.
    pub fn create_table_with_options(
        &self,
        db: &str,
        table: &str,
        page_size: u16,
    ) -> ShardResult<u64> {
        self.create_table_inner(db, table, Some(page_size), None)
    }

    /// **2PC**: 跨所有 shard 创建固定 index_type 的专用向量表.
    pub fn create_vector_table(
        &self,
        db: &str,
        table: &str,
        index_type: storage::vector_table::VectorIndexType,
    ) -> ShardResult<u64> {
        self.create_table_inner(db, table, None, Some(index_type.code()))
    }

    fn create_table_inner(
        &self,
        db: &str,
        table: &str,
        page_size: Option<u16>,
        vector_index_type: Option<u8>,
    ) -> ShardResult<u64> {
        let num_shards = self.num_shards;
        if num_shards == 0 {
            return Ok(0);
        }

        let txn_id = self.coordinator.lock().unwrap().begin_txn(
            TxnOp::CreateTable(db.to_string(), table.to_string()),
            num_shards,
        );

        let mut results: Vec<ShardResponse> = Vec::with_capacity(num_shards);
        for shard in self.shards.iter().take(num_shards) {
            let (tx, fut) = PendingReply::new();
            let req = ShardRequest::PrepareCreateTable {
                db: db.to_string(),
                table: table.to_string(),
                page_size,
                vector_index_type,
                txn_id,
                reply: tx,
            };
            shard.inbox.push_spin(req);
            results.push(block_on_v2(fut));
        }

        let mut all_ok = true;
        let mut first_error: Option<(usize, String)> = None;
        for (i, result) in results.iter().enumerate() {
            match result {
                Ok(ShardReply::PrepareOk) => {
                    self.coordinator.lock().unwrap().on_prepare_ack(txn_id, i);
                }
                Ok(other) => {
                    self.coordinator.lock().unwrap().on_prepare_fail(txn_id, i);
                    all_ok = false;
                    if first_error.is_none() {
                        first_error = Some((i, format!("unexpected reply: {other:?}")));
                    }
                }
                Err(kind) => {
                    self.coordinator.lock().unwrap().on_prepare_fail(txn_id, i);
                    all_ok = false;
                    if first_error.is_none() {
                        first_error = Some((i, format!("{kind:?}")));
                    }
                }
            }
        }

        if all_ok {
            let mut commit_failed: Option<(usize, String)> = None;
            for (i, shard) in self.shards.iter().take(num_shards).enumerate() {
                let (tx, fut) = PendingReply::new();
                let req = ShardRequest::CommitCreateTable {
                    db: db.to_string(),
                    table: table.to_string(),
                    txn_id,
                    reply: tx,
                };
                shard.inbox.push_spin(req);
                // ⭐ 审计新 P1-13: commit 失败显式报错 (勿静默 Ok)
                match block_on_v2(fut) {
                    Ok(_) => {
                        self.coordinator.lock().unwrap().on_commit_ack(txn_id, i);
                    }
                    Err(kind) => {
                        if commit_failed.is_none() {
                            commit_failed = Some((i, format!("{kind:?}")));
                        }
                    }
                }
            }
            match commit_failed {
                None => Ok(0),
                Some((shard_id, reason)) => Err(ShardError::CommitFailed {
                    op: format!("create_table({db}.{table})"),
                    shard_id,
                    reason,
                }),
            }
        } else {
            let (err_shard, err_reason) = first_error.unwrap_or((0, "unknown".into()));
            for (i, result) in results.iter().enumerate() {
                let is_prepare_ok = matches!(result, Ok(ShardReply::PrepareOk));
                if is_prepare_ok {
                    let (tx, fut) = PendingReply::new();
                    let req = ShardRequest::AbortCreateTable {
                        db: db.to_string(),
                        table: table.to_string(),
                        txn_id,
                        reply: tx,
                    };
                    self.shards[i].inbox.push_spin(req);
                    if block_on_v2(fut).is_ok() {
                        self.coordinator.lock().unwrap().on_abort_ack(txn_id, i);
                    }
                }
            }
            Err(ShardError::PrepareFailed {
                op: format!("create_table({db}.{table})"),
                shard_id: err_shard,
                reason: err_reason,
            })
        }
    }

    // =================================================================
    // ⭐ T15: 异步 2PC API
    // =================================================================

    /// 异步 2PC create_db, using the manager default page size.
    pub async fn create_db_async(&self, db: &str) -> ShardResult<()> {
        self.create_db_async_with_page_size(db, self.default_page_size)
            .await
    }

    /// 异步 2PC create_db with an explicit immutable page size.
    pub async fn create_db_async_with_page_size(
        &self,
        db: &str,
        page_size: u16,
    ) -> ShardResult<()> {
        if !storage::SUPPORTED_PAGE_SIZES.contains(&page_size) {
            return Err(ShardError::StorageError(format!(
                "unsupported page size: {page_size}"
            )));
        }
        let num_shards = self.num_shards;
        if num_shards == 0 {
            return Ok(());
        }
        let txn_id = self
            .coordinator
            .lock()
            .unwrap()
            .begin_txn(TxnOp::CreateDb(db.to_string()), num_shards);

        // Prepare 阶段: 并发发给所有 shard
        let mut prepare_futs: Vec<BoxedShardFuture> = Vec::with_capacity(num_shards);
        for shard in self.shards.iter().take(num_shards) {
            let (tx, fut) = PendingReply::new();
            let req = ShardRequest::PrepareCreateDb {
                db: db.to_string(),
                page_size,
                txn_id,
                reply: tx,
            };
            shard.inbox.push_spin(req);
            let f: BoxedShardFuture = Box::pin(fut);
            prepare_futs.push(f);
        }
        // ⭐ 并发 await 所有 prepare future
        let results: Vec<ShardResponse> = {
            // 用 futures join_all 模式: 逐个 await
            let mut out = Vec::with_capacity(num_shards);
            for f in prepare_futs {
                out.push(f.await);
            }
            out
        };

        // 决定 Commit/Abort (同步逻辑, 因为涉及 coordinator 状态机)
        let mut all_ok = true;
        let mut first_error: Option<(usize, String)> = None;
        for (i, result) in results.iter().enumerate() {
            match result {
                Ok(ShardReply::PrepareOk) => {
                    self.coordinator.lock().unwrap().on_prepare_ack(txn_id, i);
                }
                Ok(other) => {
                    self.coordinator.lock().unwrap().on_prepare_fail(txn_id, i);
                    all_ok = false;
                    if first_error.is_none() {
                        first_error = Some((i, format!("unexpected reply: {other:?}")));
                    }
                }
                Err(kind) => {
                    self.coordinator.lock().unwrap().on_prepare_fail(txn_id, i);
                    all_ok = false;
                    if first_error.is_none() {
                        first_error = Some((i, format!("{kind:?}")));
                    }
                }
            }
        }

        if all_ok {
            // Commit 阶段: 同样并发
            let mut commit_futs: Vec<BoxedShardFuture> = Vec::with_capacity(num_shards);
            for shard in self.shards.iter().take(num_shards) {
                let (tx, fut) = PendingReply::new();
                let req = ShardRequest::CommitCreateDb {
                    db: db.to_string(),
                    txn_id,
                    reply: tx,
                };
                shard.inbox.push_spin(req);
                let f: BoxedShardFuture = Box::pin(fut);
                commit_futs.push(f);
            }
            for (i, f) in commit_futs.into_iter().enumerate() {
                if f.await.is_ok() {
                    self.coordinator.lock().unwrap().on_commit_ack(txn_id, i);
                }
            }
            Ok(())
        } else {
            let (err_shard, err_reason) = first_error.unwrap_or((0, "unknown".into()));
            let mut abort_futs: Vec<(usize, BoxedShardFuture)> = Vec::new();
            for (i, result) in results.iter().enumerate() {
                let is_prepare_ok = matches!(result, Ok(ShardReply::PrepareOk));
                if is_prepare_ok {
                    let (tx, fut) = PendingReply::new();
                    let req = ShardRequest::AbortCreateDb {
                        db: db.to_string(),
                        txn_id,
                        reply: tx,
                    };
                    self.shards[i].inbox.push_spin(req);
                    let f: BoxedShardFuture = Box::pin(fut);
                    abort_futs.push((i, f));
                }
            }
            for (i, f) in abort_futs {
                if f.await.is_ok() {
                    self.coordinator.lock().unwrap().on_abort_ack(txn_id, i);
                }
            }
            Err(ShardError::PrepareFailed {
                op: format!("create_db({db})"),
                shard_id: err_shard,
                reason: err_reason,
            })
        }
    }

    /// 异步 2PC create_table, 固定使用 segment_v2.
    pub async fn create_table_async(&self, db: &str, table: &str) -> ShardResult<u64> {
        self.create_table_async_inner(db, table, None, None).await
    }

    /// 异步 2PC create_table (显式页大小), 固定使用 segment_v2.
    pub async fn create_table_with_options_async(
        &self,
        db: &str,
        table: &str,
        page_size: u16,
    ) -> ShardResult<u64> {
        self.create_table_async_inner(db, table, Some(page_size), None)
            .await
    }

    /// 异步 2PC: 创建固定 index_type 的专用向量表.
    pub async fn create_vector_table_async(
        &self,
        db: &str,
        table: &str,
        index_type: storage::vector_table::VectorIndexType,
    ) -> ShardResult<u64> {
        self.create_table_async_inner(db, table, None, Some(index_type.code()))
            .await
    }

    async fn create_table_async_inner(
        &self,
        db: &str,
        table: &str,
        page_size: Option<u16>,
        vector_index_type: Option<u8>,
    ) -> ShardResult<u64> {
        let num_shards = self.num_shards;
        if num_shards == 0 {
            return Ok(0);
        }
        let txn_id = self.coordinator.lock().unwrap().begin_txn(
            TxnOp::CreateTable(db.to_string(), table.to_string()),
            num_shards,
        );

        let mut prepare_futs: Vec<BoxedShardFuture> = Vec::with_capacity(num_shards);
        for shard in self.shards.iter().take(num_shards) {
            let (tx, fut) = PendingReply::new();
            let req = ShardRequest::PrepareCreateTable {
                db: db.to_string(),
                table: table.to_string(),
                page_size,
                vector_index_type,
                txn_id,
                reply: tx,
            };
            shard.inbox.push_spin(req);
            let f: BoxedShardFuture = Box::pin(fut);
            prepare_futs.push(f);
        }
        let results: Vec<ShardResponse> = {
            let mut out = Vec::with_capacity(num_shards);
            for f in prepare_futs {
                out.push(f.await);
            }
            out
        };

        let mut all_ok = true;
        let mut first_error: Option<(usize, String)> = None;
        for (i, result) in results.iter().enumerate() {
            match result {
                Ok(ShardReply::PrepareOk) => {
                    self.coordinator.lock().unwrap().on_prepare_ack(txn_id, i);
                }
                Ok(other) => {
                    self.coordinator.lock().unwrap().on_prepare_fail(txn_id, i);
                    all_ok = false;
                    if first_error.is_none() {
                        first_error = Some((i, format!("unexpected reply: {other:?}")));
                    }
                }
                Err(kind) => {
                    self.coordinator.lock().unwrap().on_prepare_fail(txn_id, i);
                    all_ok = false;
                    if first_error.is_none() {
                        first_error = Some((i, format!("{kind:?}")));
                    }
                }
            }
        }

        if all_ok {
            let mut commit_futs: Vec<BoxedShardFuture> = Vec::with_capacity(num_shards);
            for shard in self.shards.iter().take(num_shards) {
                let (tx, fut) = PendingReply::new();
                let req = ShardRequest::CommitCreateTable {
                    db: db.to_string(),
                    table: table.to_string(),
                    txn_id,
                    reply: tx,
                };
                shard.inbox.push_spin(req);
                commit_futs.push(Box::pin(fut));
            }
            let mut commit_failed: Option<(usize, String)> = None;
            for (i, f) in commit_futs.into_iter().enumerate() {
                // ⭐ 审计新 P1-13: commit 失败显式报错 (勿静默 Ok)
                match f.await {
                    Ok(_) => {
                        self.coordinator.lock().unwrap().on_commit_ack(txn_id, i);
                    }
                    Err(kind) => {
                        if commit_failed.is_none() {
                            commit_failed = Some((i, format!("{kind:?}")));
                        }
                    }
                }
            }
            match commit_failed {
                None => Ok(0),
                Some((shard_id, reason)) => Err(ShardError::CommitFailed {
                    op: format!("create_table({db}.{table})"),
                    shard_id,
                    reason,
                }),
            }
        } else {
            let (err_shard, err_reason) = first_error.unwrap_or((0, "unknown".into()));
            let mut abort_futs: Vec<(usize, BoxedShardFuture)> = Vec::new();
            for (i, result) in results.iter().enumerate() {
                let is_prepare_ok = matches!(result, Ok(ShardReply::PrepareOk));
                if is_prepare_ok {
                    let (tx, fut) = PendingReply::new();
                    let req = ShardRequest::AbortCreateTable {
                        db: db.to_string(),
                        table: table.to_string(),
                        txn_id,
                        reply: tx,
                    };
                    self.shards[i].inbox.push_spin(req);
                    abort_futs.push((i, Box::pin(fut)));
                }
            }
            for (i, f) in abort_futs {
                if f.await.is_ok() {
                    self.coordinator.lock().unwrap().on_abort_ack(txn_id, i);
                }
            }
            Err(ShardError::PrepareFailed {
                op: format!("create_table({db}.{table})"),
                shard_id: err_shard,
                reason: err_reason,
            })
        }
    }

    /// 路由: 用 db name + table + key hash.
    /// ⭐ 审计 P2 (2026-10-17): 委托 `router::route_hash` (唯一实现, 防三处漂移).
    fn route_db_table_key(&self, db: &str, table: &str, key: &[u8]) -> ShardId {
        // 必须与 worker 使用同一份生效路由配置. 旧实现这里硬编码 FNV,
        // 导致 affinity/legacy 下 ShardManager API 与 worker 把同一 key 发到不同 shard.
        self.router.route(db, table, key)
    }

    /// 关闭所有 shard 线程, 干净退出.
    /// ⭐ 优雅关闭 (经 `&self`, **不要求 Arc 独占**) — 审计新 P1-18.
    ///
    /// 旧退出路径 (main.rs) 用 `Arc::try_unwrap(mgr)` 拿独占引用再调
    /// `close(self)`; 但 `sql_shared.cluster_ctl` 等处持有 Arc 克隆,
    /// try_unwrap 必失败 → close 被跳过 → shard 线程被进程退出硬杀,
    /// nowchunks 里的 dirty data **每次关机都丢** (最近写入窗口).
    ///
    /// 本方法两步: ① flush 全部 shard (dirty data 落盘, durability 关键);
    /// ② 发 Shutdown 等各 shard 确认退出. 幂等 (重复调用直接返回).
    pub fn shutdown(&self) -> ShardResult<()> {
        if self
            .shutdown_started
            .swap(true, std::sync::atomic::Ordering::AcqRel)
        {
            return Ok(());
        }
        // 1. flush: 把各 shard nowchunks 的 dirty data 落盘
        for shard in &self.shards {
            let (tx, fut) = PendingReply::new();
            shard.inbox.push_spin(ShardRequest::Flush { reply: tx });
            if block_on_v2(fut).is_err() {
                return Err(ShardError::ChannelClosed);
            }
        }
        // 2. Shutdown: 等各 shard 确认 (它们随后自行退出循环)
        for shard in &self.shards {
            let (tx, fut) = PendingReply::new();
            // 忽略 send 错误 (shard 可能已死)
            shard.inbox.push_spin(ShardRequest::Shutdown { reply: tx });
            // 等 reply (block_on_v2 已有超时, 不会死锁)
            let _ = block_on_v2(fut);
        }
        Ok(())
    }

    pub fn close(mut self) -> ShardResult<()> {
        // 1. 停机握手 (flush + Shutdown; 若调用方已 shutdown 过则为幂等 no-op)
        self.shutdown()?;

        // 2. drop senders (让 mpsc 关闭, shard loop 也会 break)
        drop(std::mem::take(&mut self.shards));

        // 3. join 所有线程
        for (i, join) in std::mem::take(&mut self.threads).into_iter().enumerate() {
            join.join().map_err(|_| ShardError::JoinPanic(i))?;
        }
        Ok(())
    }

    /// ⭐ Flush all shards: 把所有 shard 的 nowchunks dirty data 落盘到磁盘并插入 chunk_list.
    ///
    /// 调用后所有数据 durability = disk + chunk_list 命中, 不依赖 nowchunks.
    ///
    /// **用法**: 长时间 batch 写后, 想 verify 数据一致性时调用一次.
    pub fn flush_all(&self) -> ShardResult<()> {
        for shard in &self.shards {
            let (tx, fut) = PendingReply::new();
            shard.inbox.push_spin(ShardRequest::Flush { reply: tx });
            if block_on_v2(fut).is_err() {
                return Err(ShardError::ChannelClosed);
            }
        }
        Ok(())
    }
}

impl Drop for ShardManager {
    /// RAII 兜底: 忘记显式 `close()`/`shutdown()` 时 (典型: 测试只 `drop(mgr)`,
    /// 或 panic unwind), 在此停 shard 线程并 join.
    ///
    /// 没有这层兜底时, 泄漏的 shard 线程会带着引擎无限空转 (idle 循环 10ms
    /// poll 唤醒驱动持久化检查), 直到进程退出 — 测试套件里每个未 close 的
    /// manager 泄漏 num_shards 个持续耗 CPU 的线程.
    ///
    /// 与显式路径幂等兼容: `close()` 已 take 空字段 + `shutdown()` 有
    /// `shutdown_started` 标志, 本实现随后为 no-op.
    fn drop(&mut self) {
        // flush + Shutdown (尽力而为: 失败也继续停线程, 不让泄漏线程空转)
        let _ = self.shutdown();
        drop(std::mem::take(&mut self.shards));
        for join in std::mem::take(&mut self.threads) {
            let _ = join.join();
        }
    }
}

// =====================================================================
// shard 线程主函数
// =====================================================================

/// `block_on_io` 自旋轮数上界 (超过则 yield 让出 CPU).
pub(crate) const BLOCK_ON_SPIN_ROUNDS: u32 = 64;

/// ⭐ String RMW: INCR/DECR (shard 单线程内天然原子).
///
/// ⭐ 数值原生存储 (N2): 按 tag 分派 —
/// - TAG_I64: 直接 LE 读 + checked_add → 写回 TAG_I64 (8B 二进制)
/// - TAG_RAW 十进制文本 (Redis 兼容/存量): parse i64 → **结果升级为 TAG_I64**
/// - TAG_F64/F32: Redis 语义报 "not an integer"
///
/// ⭐ 审计 P1-6 (2026-10-17): 有界自旋 + yield 退避 — 前 BLOCK_ON_SPIN_ROUNDS
/// 轮 spin_loop (等即将就绪的 io_uring CQE, 省一次线程让出), 之后 yield_now
/// 让出 CPU (旧版无限自旋会烧满一个核; 现在长等待也只占调度份额, 不独占).
pub(crate) fn block_on_io<F: std::future::Future>(fut: F) -> F::Output {
    use std::task::{Context, Poll, Waker};
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    let mut fut = std::pin::pin!(fut);
    let mut spins = 0u32;
    loop {
        if let Poll::Ready(v) = fut.as_mut().poll(&mut cx) {
            return v;
        }
        spins += 1;
        if spins < BLOCK_ON_SPIN_ROUNDS {
            std::hint::spin_loop();
        } else {
            std::thread::yield_now();
        }
    }
}

/// ⭐ 异步落盘完成事件: data chunk / meta 子区 (O2) / compact 两阶段 (G2).
pub(crate) enum FlushDone {
    Data(storage::PageKey, std::io::Result<()>),
    /// meta 子区快照写盘结果: (window, sub_start, sub_len, 写盘结果)
    Meta(u32, u16, u16, std::io::Result<()>),
    /// ⭐ meta log (实验): (完成回执, 日志追加结果, mate 合并结果).
    /// merge=None 时第 3 项恒为 Ok (纯 append 作业).
    MetaLog(
        Box<storage::pager::MetaLogDoneBundle>,
        std::io::Result<()>,
        std::io::Result<()>,
    ),
    /// G2 阶段 1 完成: 布局 + 按布局读回的活页字节
    CompactRead(storage::pager::CompactReadDone),
    /// G2 阶段 2 完成: (dst, src, moves, 写结果)
    CompactWrite(
        storage::PageKey,
        storage::PageKey,
        Vec<(u64, storage::PidLocation, u16)>,
        std::io::Result<()>,
    ),
    /// Low-priority read-ahead triggered by repeated page-tier misses.
    ChunkPromotion(storage::PageKey, std::io::Result<Vec<u8>>),
}

/// ⭐ 异步落盘完成槽: 落盘协程 push 完成事件, 主循环收割 (单线程 Rc, 无锁).
pub(crate) type FlushDoneSlot = std::rc::Rc<std::cell::RefCell<Vec<FlushDone>>>;
