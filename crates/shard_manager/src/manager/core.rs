// ShardManager impl 子模块：core.
use super::*;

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
    pub(super) fn refresh_db_view(&self) {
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
    pub(super) fn route_batch_op(&self, op: &BatchOp) -> Result<ShardId, String> {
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

    /// 路由: 用 db name + table + key hash.
    /// ⭐ 审计 P2 (2026-10-17): 委托 `router::route_hash` (唯一实现, 防三处漂移).
    pub(super) fn route_db_table_key(&self, db: &str, table: &str, key: &[u8]) -> ShardId {
        // 必须与 worker 使用同一份生效路由配置. 旧实现这里硬编码 FNV,
        // 导致 affinity/legacy 下 ShardManager API 与 worker 把同一 key 发到不同 shard.
        self.router.route(db, table, key)
    }
}
