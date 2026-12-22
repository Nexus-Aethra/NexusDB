// worker 状态结构定义（从 worker/mod.rs 拆出）。
use super::*;

// =====================================================================
// ⭐ X3 (SQL 落地): worker 端规划器的聚合/上下文状态
// =====================================================================

/// CREATE TABLE: SetSchemaOp 广播聚合 (N shard 各一份 PutOk).
pub(crate) struct SqlDdlAgg {
    pub(crate) remaining: usize,
    pub(crate) error: Option<String>,
    /// 成功后填 worker schema 缓存的 key/值.
    pub(crate) key: (String, String),
    pub(crate) schema: std::sync::Arc<TableSchema>,
    /// ⭐ F79: ALTER (非 CREATE) — 完成时递增 ddl_epoch 使其他 worker 旧 schema 缓存失效.
    pub(crate) alter: bool,
}

/// SELECT 索引路径: IndexScan 广播聚合.
/// 完成时: (val, pk) 排序 → decode row → 全条件残余过滤 → LIMIT → 渲染.
pub(crate) struct SqlSelectAgg {
    pub(crate) remaining: usize,
    pub(crate) error: Option<String>,
    pub(crate) rows: Vec<storage::sql_rows::IndexEntry>,
    /// ⭐ v2 (F62): 本语句若是事务内的读 → (db, table) 坐标; 回包到达时把
    /// 每行 (pk, row 指纹) 登记进 conn.txn.read_set (OCC 验证用).
    /// None = 非事务内读, 零开销.
    pub(crate) txn_read: Option<(String, String)>,
    pub(crate) schema: std::sync::Arc<TableSchema>,
    pub(crate) conds: Pred<Cond>,
    pub(crate) limit: Option<u32>,
    /// ⭐ O1: 投影列号 (渲染只出这些列, 顺序 = 投影序).
    pub(crate) proj: Vec<u16>,
    /// ⭐ O1: 覆盖索引 — Some((索引列号, pk 列号)) 时条目免回表,
    /// 行值从 (val, pk) 重建 (仅这两列有值; 覆盖判定保证过滤/投影不越界).
    pub(crate) cover: Option<(u16, u16)>,
    /// ⭐ O3: 唯一索引等值查询 — 首个非空 Rows 即回复 (早停).
    pub(crate) unique_early: bool,
    /// ⭐ O3: 已回复 (早停后续收迟到回包只减计数丢结果, 防重复 complete).
    pub(crate) done: bool,
    /// ⭐ S1: DML 两阶段 — Some 时本聚合是 DELETE/UPDATE 的 phase1
    /// (收行过滤取 pk, 完成后发 phase2 而非渲染结果集).
    pub(crate) dml: Option<SqlDmlAction>,
    /// ⭐ G2 (F63): 广义聚合计划 (Some = GROUP BY/聚合函数路径).
    pub(crate) agg_spec: Option<AggSpec>,
    /// ⭐ S1: phase2 发送目标 (db, table).
    pub(crate) dml_target: Option<(std::sync::Arc<str>, String)>,
    /// ⭐ S2: ORDER BY (列号, desc); 非空时 shard limit 不下推 (需全量排序).
    pub(crate) order: Vec<(u16, bool)>,
    /// ⭐ M2b (2026-08): 排序消排 — ORDER BY 单列 ASC 且 == 索引列 →
    /// 索引序即排序序, worker 端免 sql_order_cmp 全量排序; 配合 top-k 下推.
    pub(crate) sorted: bool,
    /// ⭐ S2: OFFSET (排序后跳过).
    pub(crate) offset: u32,
    /// ⭐ S2: COUNT(*) — 输出单行计数 (免投影; limit/offset 不影响计数).
    pub(crate) count: bool,
    /// ⭐ F76: 投影输出列名 (与 proj 同序; None = 用 schema 列名, 空 vec = 全 None).
    pub(crate) out_names: Vec<Option<String>>,
    /// ⭐ compat: 表达式投影 — 与 proj 同长; Some(bound) = 该输出列为表达式求值
    /// (JSONB 取字段; base 列号已含于 proj), None = 直接输出 proj 列.
    pub(crate) expr_proj: Vec<Option<BoundExpr>>,
    /// ⭐ P0-2: 投影下推 — 非空 = shard 只回这些列 (行内列序 = 下标).
    /// 仅简单 SELECT (无 ORDER/聚合/COUNT/DML/覆盖索引) 的 FullScan 启用.
    pub(crate) down_proj: Vec<u16>,
    /// ⭐ P0-2: 投影下推收行 (与 down_proj 同序; 仅 down_proj 非空时使用).
    pub(crate) plain_rows: Vec<Vec<ColValue>>,
}

/// ⭐ S1: 两阶段 DML 的动作 (phase2 每 pk 一发).
/// ⭐ PG 兼容: Update 的 sets 支持值或表达式 (SetVal), 表达式由 shard 端
/// `row_update` 读旧行后求值 (原子读改写).
#[derive(Clone)]
pub(crate) enum SqlDmlAction {
    Delete,
    Update(Vec<(u16, storage::row::SetVal)>),
}

/// ⭐ F67/F68 (JOIN): N 表左深 hash join 状态机阶段.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum JoinPhase {
    /// 拉取 tables[idx] 的 schema (单 shard GetSchemaOp).
    FetchSchema(usize),
    /// 广播 gather tables[idx] (ScanFiltered).
    Gather(usize),
    /// ⭐ M3-2: 收集表行数 (双表 Inner 驱动选择; ctx.est_phase 0=tables[0], 1=tables[1]).
    EstimateRows,
}

/// ⭐ F68 (JOIN): 参与 JOIN 的单表运行态.
pub(crate) struct JoinTable {
    pub(crate) table: std::sync::Arc<str>,
    pub(crate) alias: String,
    pub(crate) schema: Option<std::sync::Arc<TableSchema>>,
    /// 下推投影列号 (升序; 与 rows 每行位置一一对应).
    pub(crate) proj: Vec<u16>,
    pub(crate) rows: Vec<Vec<ColValue>>,
    /// ⭐ F75: 派生表预填 (rows 已物化, schema 合成) — kickoff/gather 跳过其 fetch/scan.
    pub(crate) prefilled: bool,
}

/// ⭐ F67/F68 (JOIN): N 表左深 hash join 上下文 (worker 完成点执行).
/// 顺序: 逐表补 schema → 逐表 Gather (广播 ScanFiltered) → 左深迭代 hash join 渲染.
/// tables[0] = from; tables[i+1] = joins[i].table.
pub(crate) struct SqlJoinCtx {
    pub(crate) db: std::sync::Arc<str>,
    pub(crate) tables: Vec<JoinTable>,
    pub(crate) joins: Vec<sql::JoinClause>,
    pub(crate) items: Vec<JoinItem>,
    pub(crate) conds: Pred<JoinCond>,
    pub(crate) order: Vec<(QualCol, bool)>,
    pub(crate) limit: Option<u32>,
    pub(crate) offset: Option<u32>,
    pub(crate) phase: JoinPhase,
    pub(crate) remaining: usize,
    /// ⭐ M3-2 (连接顺序): 双表 Inner 驱动交换 — 先 Gather 小表 (全量), 大表 key_set 点查.
    /// 输出列序仍按 tables 顺序 (col_offset 固定), 仅广播/gather 顺序交换.
    pub(crate) swapped: bool,
    /// ⭐ M3-2: gather 顺序 (表下标; 默认 [0,1,...], swapped 双表 [1,0]).
    pub(crate) gather_order: Vec<usize>,
    /// ⭐ M3-2/M3-4/M3-5 + 方案 A: EstimateRows 收集批次 — 0=两表行数 (合并一轮,
    /// group 0/1 区分表), 1=两表 distinct (合并一轮), 2=两表 ranges (合并一轮).
    /// 行数批收齐后两表均 ≤ EST_SKIP_STATS_ROWS → 跳过 1/2 直接决策.
    pub(crate) est_phase: u8,
    pub(crate) est_rows: [u64; 2],
    /// ⭐ M3-4: 每表索引列 distinct 基数 (ti → iid → distinct; 仅双表 Inner
    /// EstimateRows 路径收集; 无数据 = 空 map, index_hint 退化为取第一个 Eq).
    pub(crate) join_distinct: Vec<std::collections::HashMap<u32, u64>>,
    /// ⭐ M3-5: 每表索引列 (min, max) 有序字节 (ti → iid → (min,max); 范围候选占比).
    pub(crate) join_ranges: JoinRanges,
}

/// ⭐ F67 (JOIN): 单侧 gather 行数上限 (止 worker OOM; 超限报错).
pub(crate) const JOIN_MAX_ROWS: usize = 262_144;

/// ⭐ F70 (JOIN): 键集合下推上限 (超阈退回全表扫; 海量点查劣于全扫).
pub(crate) const JOIN_KEYSET_MAX: usize = 1024;

// SQL 规划/执行状态结构体已拆至 sql_state.rs (解耦 2026-08), 见上方 re-export.

/// 单个连接状态.
pub(crate) struct ConnState {
    pub(crate) fd: RawFd,
    pub(crate) stream: TcpStream,
    /// ⭐ 审计 P2 (2026-10-17): 最近一次从该连接读到数据的时刻 (idle 回收用).
    /// worker 主循环按 `KvLimits::idle_timeout_secs` 周期性扫描.
    pub(crate) last_activity: std::time::Instant,
    /// ⭐ F83: TLS 会话 (None = 明文; Some = 已 STARTTLS 升级, recv/send 走 rustls).
    pub(crate) tls: Option<Box<rustls::ServerConnection>>,
    pub(crate) read_buf: Vec<u8>,
    /// epoll worker 的非 TLS 输出缓冲。写端拥塞时等待 EPOLLOUT，避免占用
    /// worker 自旋；协程 worker 保持原有路径，不启用此缓冲。
    pub(crate) write_buf: Vec<u8>,
    pub(crate) write_pos: usize,
    pub(crate) epoll_write_buffering: bool,
    /// ⭐ 2026-10-17 (审计新 P1-4): 本连接由**协程** worker 服务.
    /// 协程的 recv_async 读路径无 TLS 解密分支 — TLS 升级后密文会被当
    /// 明文解析 (握手挂死). 该标记让协议层在协程连接上显式拒绝 TLS 升级.
    pub(crate) coro_worker: bool,
    /// 当前 epoll 是否已注册 EPOLLOUT；仅状态切换时 EPOLL_CTL_MOD，避免每条
    /// 回包额外 syscall。
    pub(crate) epoll_write_armed: bool,
    pub(crate) output_overflowed: bool,
    pub(crate) proto: ProtocolKind,
    /// ⭐ 解耦 (Phase 3/T3.3): per-conn 默认表 (共享 worker 池按连接取).
    pub(crate) default_table: std::sync::Arc<str>,
    /// ⭐ 解耦 (Phase 3/T3.3): per-conn 协议长度限制 (共享 worker 池按连接取).
    pub(crate) limits: crate::protocol::KvLimits,
    /// ⭐ 解耦 (Phase 3/T3.3): per-conn 认证密码 (共享 worker 池按连接取).
    pub(crate) auth_password: Option<String>,
    /// ⭐ 解耦 (Phase 3/T3.3): per-conn TLS 配置 (共享 worker 池按连接取).
    pub(crate) tls_config: Option<std::sync::Arc<rustls::ServerConfig>>,
    /// RESP: 是否已通过 AUTH (无密码配置时恒 true).
    pub(crate) authenticated: bool,
    /// ⭐ 审计 P2 (2026-10-17): 本连接连续认证失败次数 (达 `MAX_FAILS_PER_CONN`
    /// 即断开, 防单连接内无限猜口令).
    pub(crate) auth_failures: u32,
    /// RESP: 下一条命令分配的 seq (作为 ShardTask.req_id).
    pub(crate) next_seq: u64,
    /// RESP: 下一个应发送的 seq (FIFO 重排游标).
    pub(crate) next_to_send: u64,
    /// RESP: 已就绪但前面还有洞的回复字节.
    pub(crate) pending: BTreeMap<u64, Vec<u8>>,
    /// RESP 单次输入解析期间按 shard 暂存的单任务。循环结束或遇到直接分组任务前
    /// 批量投递，保留同 shard FIFO，同时合并 pending/eventfd 原子操作。
    pub(crate) resp_task_batches: Vec<Vec<ShardTask>>,
    /// RESP: DEL 多 key 聚合 (seq → 状态).
    pub(crate) del_agg: HashMap<u64, DelAgg>,
    /// RESP: MGET 聚合 (seq → 状态).
    pub(crate) mget_agg: HashMap<u64, MGetAgg>,
    /// RESP: MSET 聚合 (seq → 状态).
    pub(crate) mset_agg: HashMap<u64, MSetAgg>,
    /// RESP: EXISTS 聚合 (seq → 状态).
    pub(crate) exists_agg: HashMap<u64, ExistsAgg>,
    /// RESP: STRLEN/TYPE 的 Get 语义转换 (seq → kind).
    pub(crate) get_kind: HashMap<u64, GetKind>,
    /// RESP: GETRANGE 的 (start, end) 参数 (seq → 参数; Get 后切片).
    pub(crate) getrange_ctx: HashMap<u64, (i64, i64)>,
    /// RESP: MSETNX 聚合 (seq → 状态).
    pub(crate) msetnx_agg: HashMap<u64, MSetNxAgg>,
    /// RESP: Pairs 结果渲染形态 (HGETALL/HKEYS/HVALS/HSCAN).
    pub(crate) pairs_kind: HashMap<u64, PairsKind>,
    /// RESP: HMSET 的 Integer 结果改回 +OK.
    pub(crate) hmset_ok: std::collections::HashSet<u64>,
    /// RESP: Members 结果渲染形态 (SMEMBERS/SSCAN/SPOP...).
    pub(crate) members_kind: HashMap<u64, MembersKind>,
    /// RESP: SINTER/SUNION/SDIFF 聚合 (seq → 状态).
    pub(crate) setalg_agg: HashMap<u64, SetAlgAgg>,
    /// ⭐ C1: ZMSCORE 的 Values 按裸 bulk 渲染 (score 串已成形, 不走 render tag).
    pub(crate) values_raw: std::collections::HashSet<u64>,
    /// ⭐ C3: *STORE 第二阶段聚合 (seq → 状态).
    pub(crate) store_agg: HashMap<u64, StoreFinishAgg>,
    /// ⭐ C3: ZINTERSTORE/ZUNIONSTORE 源聚合 (seq → 状态).
    pub(crate) zstore_agg: HashMap<u64, ZStoreAgg>,
    /// ⭐ Phase G: Geo 渲染上下文 (seq → 状态).
    pub(crate) geo_ctx: HashMap<u64, GeoCtx>,
    /// ⭐ Phase B: Bitmap 读渲染上下文 (seq → 状态).
    pub(crate) bit_ctx: HashMap<u64, BitCtx>,
    /// ⭐ D3 (分库): 当前连接选中的 db (SELECT n 翻译后的 name; 断连重置).
    pub(crate) current_db: std::sync::Arc<str>,
    /// ⭐ T2 (分表): 表名前缀 → Arc<str> 缓存 (免热路径每 op 一次 String 分配).
    pub(crate) table_cache: HashMap<Vec<u8>, std::sync::Arc<str>>,
    /// ⭐ X3 (SQL): worker 级共享缓存 (schema + 索引路由; 同 worker 全 conn 共享).
    pub(crate) sql_cache: SharedSqlCache,
    /// ⭐ ORM-B2: 进程级共享路由缓存 (跨 worker/门面).
    pub(crate) sql_shared: std::sync::Arc<SqlSharedRoutes>,
    /// ⭐ X3: CREATE TABLE 的 SetSchemaOp 广播聚合 (seq → 状态).
    pub(crate) sql_ddl_agg: HashMap<u64, SqlDdlAgg>,
    /// ⭐ S1: DML 计数聚合 (多行 INSERT / DELETE·UPDATE phase2 / DROP 广播).
    pub(crate) sql_dml_agg: HashMap<u64, SqlDmlAgg>,
    /// ⭐ PG 兼容 (FMT_VER 8): FK 级联 — 根/子 DELETE 的 phase1 收的
    /// (表, 被删 pk) 列表 (Fire::Dml 存; DmlAgg 完成时触发/推进级联).
    pub(crate) cascade_pending: HashMap<u64, CascadePending>,
    /// ⭐ PG 兼容: 级联子任务 (伪高位 seq → 完成时推进, 不回包).
    pub(crate) cascade_jobs: HashMap<u64, CascadeJob>,
    /// ⭐ PG 兼容: 级联根状态 (主 DELETE seq → 计数/失败/防环).
    pub(crate) cascade_roots: HashMap<u64, crate::worker::sql_cascade::CascadeRoot>,
    /// ⭐ PG 兼容: 级联伪 seq 计数器.
    pub(crate) cascade_seq_ctr: u64,
    /// ⭐ PG 兼容 (引用完整性, FMT_VER 8): 外键 INSERT 存在性预检 (seq → 状态).
    pub(crate) sql_fk_ins: HashMap<u64, SqlFkIns>,
    /// ⭐ PG 兼容 (审计 P1-4): 父表 DELETE 前置 RESTRICT 预检 (seq → 状态).
    pub(crate) fk_restr: HashMap<u64, FkRestrSt>,
    /// ⭐ 审计 P1-4: 已补注全库 FK 反向索引的 db (CatalogDump 一次性, per-conn).
    pub(crate) fk_catalog_done: std::collections::HashSet<String>,
    /// ⭐ PG 兼容 (multi-statement): 原 seq → 多语句顺序执行状态.
    pub(crate) multi_stmt: HashMap<u64, MultiStmt>,
    /// ⭐ PG 兼容 (multi-statement): 子 seq → 原 seq (DDL/DML 完成时回映射推进).
    pub(crate) multi_sub_seq: HashMap<u64, u64>,
    /// ⭐ 巨型 INSERT 防死锁 (2026-08): worker reply bus + 路由上下文 — 批量 push
    /// 超过 inbox/reply_bus 容量时, 在 push 循环内先 drain reply_bus 处理回包,
    /// 打破 worker(等 inbox)↔shard(等 reply_bus) 循环等待.
    pub(crate) reply_bus: SharedTaskReplyBus,
    pub(crate) reply_db_view: std::sync::Arc<shard_manager::DbDirView>,
    pub(crate) reply_worker_id: u32,
    pub(crate) reply_num_shards: usize,
    pub(crate) reply_default_db: std::sync::Arc<str>,
    pub(crate) reply_shard_inboxes: Vec<SharedTaskInbox>,
    /// ⭐ 事务 v1 (F61): 当前事务缓冲 (None = autocommit).
    pub(crate) txn: Option<TxnState>,
    /// ⭐ 事务 v1 (F61): PG 语义 — 事务内语句出错后拒后续 (25P02),
    /// COMMIT/ROLLBACK 清位. MySQL 语义不置位 (语句失败事务继续).
    pub(crate) txn_failed: bool,
    /// ⭐ 事务 v1 (F61): COMMIT 聚合 (seq → 多 shard TxnApply 计数).
    pub(crate) sql_txn_agg: HashMap<u64, SqlTxnAgg>,
    /// ⭐ F65: 全局 UNIQUE INSERT 编排 (seq → 状态机).
    pub(crate) sql_unique_ins: HashMap<u64, SqlUniqueIns>,
    /// ⭐ F66: 系统表查询挂起 (seq → spec; CatalogDump 回来后合成).
    pub(crate) sql_sysq: HashMap<u64, SysQuerySpec>,
    /// SegmentStats 全 shard 观测聚合 (seq → state).
    pub(crate) sql_seg_stats: HashMap<u64, SegStatsAgg>,
    /// ⭐ F67 (JOIN): 两表 hash join 顺序状态机 (seq → ctx).
    pub(crate) sql_join: HashMap<u64, SqlJoinCtx>,
    /// ⭐ F71 (子查询): WHERE 子查询编排 (seq → ctx).
    pub(crate) sql_subq: HashMap<u64, SubqCtx>,
    /// ⭐ F72 (派生表): FROM 派生表编排 (seq → ctx).
    pub(crate) sql_derived: HashMap<u64, DerivedCtx>,
    /// ⭐ v2 (F62): 连接级默认隔离级别/读写属性 (SET SESSION TRANSACTION).
    pub(crate) default_iso: sql::TxnIso,
    pub(crate) default_ro: bool,
    /// ⭐ X3: SELECT 索引路径广播聚合 (seq → 状态).
    pub(crate) sql_select_agg: HashMap<u64, SqlSelectAgg>,
    /// ⭐ X3: SELECT pk 点查渲染上下文 (seq → 状态).
    pub(crate) sql_row_ctx: HashMap<u64, SqlRowCtx>,
    /// ⭐ X3: schema miss 挂起的语句 (seq → 语句; GetSchemaOp 回来后续跑).
    pub(crate) sql_pending: HashMap<u64, PendingSql>,
    /// RESP 行适配: schema miss 后等待判定/回落的 HGET.
    pub(crate) resp_sql_pending_hget: HashMap<u64, PendingRespSqlHGet>,
    /// RESP 行适配: schema miss 后等待判定/回落的 HSET/HMSET.
    pub(crate) resp_sql_pending_hset: HashMap<u64, PendingRespSqlHSet>,
    pub(crate) resp_sql_pending_hdel: HashMap<u64, PendingRespSqlHDel>,
    pub(crate) resp_sql_pending_hsetnx: HashMap<u64, PendingRespSqlHSetNx>,
    pub(crate) resp_sql_pending_delete: HashMap<u64, PendingRespSqlDelete>,
    pub(crate) resp_sql_pending_incr: HashMap<u64, PendingRespSqlIncr>,
    /// RESP 行适配: RowGet 回包的 field 投影上下文.
    pub(crate) resp_sql_hget: HashMap<u64, RespSqlHGetCtx>,
    /// RESP 行适配: RowUpdate 回包的 HSET/HMSET 结果上下文.
    pub(crate) resp_sql_hset: HashMap<u64, RespSqlHSetCtx>,
    pub(crate) resp_hquery: HashMap<u64, RespHQueryCtx>,
    /// ⭐ Z2 (MySQL wire): Sql conn 的握手/登录状态 (非 Sql conn 为 None).
    pub(crate) mysql: Option<MysqlState>,
    /// ⭐ S4: PG wire 状态 (0 = 等 startup, 1 = 等 password/SASL, 2 = 已认证).
    pub(crate) pg_phase: u8,
    /// ⭐ F82: PG SCRAM-SHA-256 会话状态 (仅 SCRAM 认证期非 None).
    pub(crate) pg_scram: Option<crate::protocol::pg::ScramState>,
    /// ⭐ H2: HTTP KV 请求渲染簿记 (seq → 请求上下文).
    pub(crate) http_ctx: HashMap<u64, HttpReqCtx>,
    /// ⭐ P2: MySQL 预处理语句注册表 (stmt_id → 模板).
    pub(crate) mysql_stmts: HashMap<u32, MyPrepared>,
    pub(crate) next_stmt_id: u32,
    /// ⭐ P2: COM_STMT_EXECUTE 的 seq → 结果集需用二进制协议编码.
    pub(crate) mysql_binary: std::collections::HashSet<u64>,
    /// ⭐ P3: PG 命名预处理语句 (Parse 注册; "" = unnamed, 每次覆盖).
    pub(crate) pg_stmts: HashMap<String, PgPrepared>,
    /// ⭐ P3 (portal): Parse 时 schema miss 挂起的 prepared (name → 待解析).
    pub(crate) pg_pending_prepares: HashMap<String, PgPendingPrepare>,
    /// ⭐ P3 (portal): 当前扩展批次在等 schema (Sync 到达时暂不 flush, 等续跑).
    pub(crate) pg_waiting_schema: bool,
    /// ⭐ P3 (portal): 挂起批次的 GetSchemaOp 关联 seq (回包续跑用).
    pub(crate) pg_waiting_schema_seq: u64,
    /// ⭐ P3: 扩展查询批次累积 (Parse..Sync 之间).
    pub(crate) pg_batch: PgBatch,
    /// ⭐ P3: seq → 扩展协议响应前缀 (resp_complete 单点拼接).
    pub(crate) pg_ext: HashMap<u64, Vec<u8>>,
    /// RESP: QUIT/协议错误后, 待 pending 清空即关连接.
    pub(crate) close_after_flush: bool,
}

/// ⭐ Z2: MySQL 连接登录状态机.
pub(crate) struct MysqlState {
    pub(crate) salt: [u8; 20],
    /// 0 = 等 HandshakeResponse41; 1 = 等 AuthSwitch 响应; 2 = 已认证.
    pub(crate) phase: u8,
    /// ⭐ S5: 登录报文带的 database (AuthSwitch 二段认证后再切库).
    pub(crate) pending_db: Option<String>,
}

/// ⭐ P2: MySQL 预处理语句 (conn 级注册表项).
pub(crate) struct MyPrepared {
    pub(crate) stmt: SqlStmt,
    pub(crate) params: u16,
    /// COM_STMT_EXECUTE new_params_bound=0 时复用的类型缓存.
    pub(crate) types: Option<Vec<(u8, u8)>>,
}

/// ⭐ P3: PG 命名预处理语句.
pub(crate) struct PgPrepared {
    pub(crate) stmt: SqlStmt,
    pub(crate) params: u16,
    /// Parse 声明的参数 OID (二进制格式参数解码依据; 0 = 未声明).
    pub(crate) oids: Vec<u32>,
}

/// ⭐ P3 (portal): Parse 时目标表 schema 未入 worker 缓存 → 挂起的 prepared.
/// 待 GetSchemaOp 拉回 schema 后推断参数 OID, 再插入 pg_stmts 并续跑批次.
pub(crate) struct PgPendingPrepare {
    pub(crate) _name: String,
    pub(crate) stmt: SqlStmt,
    pub(crate) params: u16,
    pub(crate) oids: Vec<u32>,
}

/// ⭐ P3: PG 扩展查询批次状态 (Parse..Sync 累积; Sync 时消费重置).
#[derive(Default)]
pub(crate) struct PgBatch {
    /// 累积的即时响应帧 (ParseComplete/BindComplete/CloseComplete/ParamDesc...).
    pub(crate) prefix: Vec<u8>,
    /// Bind 完成的待执行语句.
    pub(crate) bound: Option<SqlStmt>,
    /// Execute 收到 (无 Execute 的批次 Sync 时只回前缀).
    pub(crate) has_execute: bool,
    /// 批内错误 → skip-to-Sync (协议标准行为).
    pub(crate) error: Option<String>,
}

/// ⭐ H2: HTTP KV 请求上下文 (回包渲染 JSON 用).
pub(crate) struct HttpReqCtx {
    pub(crate) op: HttpKvOp,
    pub(crate) keep_alive: bool,
}

#[derive(Clone, Copy, PartialEq)]
pub(crate) enum HttpKvOp {
    Get,
    Put,
    Delete,
}
