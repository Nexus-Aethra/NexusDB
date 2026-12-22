//! Worker 线程池: epoll 事件循环驱动, 双协议门面 (Binary / RESP2).
//!
//! **架构**:
//! - 每个 worker 1 个线程, 1 个 epoll 事件循环
//! - epoll 监听: 所有 conn 的 readable + reply_bus eventfd
//! - conn readable: recv → parse → 校验 (KvLimits/AUTH) → route → push task_inbox[shard_id]
//! - reply eventfd: drain reply_bus → 按 conn_id 找连接 → encode → send
//!
//! **协议差异**:
//! - Binary: 帧内带 req_id, 回复乱序直发
//! - RESP: 无 req_id, per-conn 分配递增 seq 作为 req_id, 回复经重排缓冲严格 FIFO;
//!   本地命令 (PING/AUTH/超限 error) 也占 seq 进同一缓冲, 保证 pipeline 顺序
//!
//! **value 类型标签**: Put 时统一 `encode_value(TAG_RAW, ..)`, Get 回复时剥 tag;
//! vector 需走后续 GETVEC, 通用 Get 明确报错.

use std::collections::{BTreeMap, HashMap};
use std::io::{Read, Write};
use std::net::TcpStream;
use std::os::unix::io::{FromRawFd, RawFd};
use std::thread;

use crossbeam_channel::Receiver;
use shard_manager::{BatchOp, BatchResult, ShardTask, SharedTaskInbox, SharedTaskReplyBus};

use crate::acceptor::NewConn;
use crate::protocol::sql::{
    self, CmpOp, Cond, JoinCond, JoinItem, JoinKind, Pred, QualCol, SqlStmt, SqlValue,
};
use crate::protocol::{
    BinaryProtocol, DecodeOutcome, KvLimits, Protocol, Request, RespCodec, RespCommand, Response,
    SetAlgOp, validate_kv, validate_request,
};
use crate::value_codec::{VECTOR_GET_ERROR, decode_value, is_vector_value, try_render};
use storage::row::ColValue;
use storage::schema::{ColType, TableSchema};

type JoinRange = (Vec<u8>, Vec<u8>);
type JoinRanges = Vec<HashMap<u32, JoinRange>>;
type CascadePending = (std::sync::Arc<str>, String, Vec<Vec<u8>>);

/// ⭐ 拆分 (2026-08): SQL 纯工具函数 (不依赖 ConnState 状态).
mod sql_dbqual;
mod sql_util;
use sql_util::*;
/// ⭐ 拆分 (2026-08): SQL 聚合执行 (GROUP BY/聚合函数/HAVING).
mod sql_agg;
/// ⭐ PG 兼容 (FMT_VER 8): 外键级联删除编排.
mod sql_cascade;
pub(crate) use sql_cascade::{CascadeJob, cascade_job_done, cascade_kickoff, is_cascade_seq};
/// ⭐ PG 兼容 (引用完整性, FMT_VER 8): 外键 INSERT 存在性预检.
mod sql_fk;
pub(crate) use sql_fk::{all_parents_cached, sql_fk_on_reply, sql_fk_start};
/// ⭐ PG 兼容 (审计 P1-4): 父表 DELETE 前置 RESTRICT 预检.
mod sql_fk_restr;
pub(crate) use sql_fk_restr::{FkRestrSt, RestrResume, fk_restr_on_reply, fk_restr_start};
/// ⭐ ORM-B2 (解耦 2026-08): 进程级共享路由缓存 (SqlSharedRoutes/FkIncoming).
mod auth_throttle;
pub(crate) use auth_throttle::MAX_FAILS_PER_CONN;
mod sql_routes;
pub use sql_routes::{FkIncoming, SqlSharedRoutes, new_sql_shared};
pub(crate) use sql_routes::{rlock, wlock};
/// ⭐ 解耦 2026-08: RESP 跨 shard 聚合状态结构体.
mod resp_agg;
pub(crate) use resp_agg::{
    BitCtx, DelAgg, ExistsAgg, GeoCtx, GetKind, MGetAgg, MSetAgg, MSetNxAgg, MembersKind,
    PairsKind, SetAlgAgg, StoreFinishAgg, ZStoreAgg,
};
/// ⭐ 解耦 2026-08: RESP 命令分发 + 跨 shard 回包处理.
mod resp_dispatch;
/// ⭐ 解耦 2026-08: SQL 规划/执行状态结构体 (事务/聚合/JOIN/规划/schema 缓存).
mod sql_state;
pub(crate) use resp_dispatch::{
    getrange_slice, hash_route_key, push_task, push_task_grouped, resp_sql_delete_with_schema,
    resp_sql_hdel_with_schema, resp_sql_hget_with_schema, resp_sql_hset_with_schema,
    resp_sql_hsetnx_with_schema, resp_sql_incr_with_schema, try_dispatch_resp_sql_delete,
    try_dispatch_resp_sql_hdel, try_dispatch_resp_sql_hget, try_dispatch_resp_sql_hset,
    try_dispatch_resp_sql_hsetnx, try_dispatch_resp_sql_incr, try_dispatch_resp_sql_read,
};
/// ⭐ 解耦 2026-08: RESP 命令分发主函数 (拆自 resp_dispatch).
mod resp_dispatch_cmd;
pub(crate) use resp_dispatch_cmd::dispatch_resp_command;
/// ⭐ 解耦 2026-08: shard 回包处理主函数 (拆自 resp_dispatch).
mod resp_shard;
pub(crate) use resp_shard::{handle_resp_shard_result, run_dml_phase2};
/// ⭐ 解耦 2026-08: 协议 wire 入口 (HTTP 处理).
mod protocol_io;
pub(crate) use protocol_io::{
    mysql_err_packet_e, process_http_input, process_pg_input, process_sql_input,
};
pub(crate) use sql_state::{
    DerivedCtx, EST_SKIP_STATS_ROWS, MatResult, MultiStmt, PendingRespSqlDelete,
    PendingRespSqlHDel, PendingRespSqlHGet, PendingRespSqlHSet, PendingRespSqlHSetNx,
    PendingRespSqlIncr, PendingSql, RespHQueryCtx, RespSqlHGetCtx, RespSqlHSetCtx,
    RespSqlIncrDelta, RespSqlReadMode, SUBQ_IN_MAX, SegStatsAgg, SharedSqlCache, SqlDmlAgg,
    SqlFkIns, SqlPlan, SqlRowCtx, SqlTxnAgg, SqlUniqueIns, SqlWorkerCache, SubqCtx, TXN_MAX_BYTES,
    TXN_MAX_OPS, TXN_MAX_READ_SET, TxnState, UniquePhase,
};
/// ⭐ 拆分 (2026-08): SQL 语句分派/规划/执行核心.
mod sql_dispatch;
/// ⭐ 解耦 2026-08: DML 执行 (从 sql_dispatch 拆出).
mod sql_dml;
/// ⭐ 拆分 (2026-08): SQL 值评估/比较/行构建/协议字节.
mod sql_eval;
/// ⭐ 解耦 2026-08: JOIN 编排 (从 sql_dispatch 拆出).
mod sql_join;
/// ⭐ 解耦 2026-08: 系统表查询虚拟表合成 (从 sql_dispatch 拆出).
mod sql_sysquery;
/// ⭐ 解耦 2026-08: 全局 UNIQUE 约束 INSERT 编排 (从 sql_dispatch 拆出).
mod sql_unique;
pub(crate) use sql_agg::{
    AggSpec, BoundExpr, bind_scalar_expr, cmp_colvalue, eval_bound_expr, eval_json_exists,
    materialize_select_agg, render_select_agg, sql_run_agg_select,
};
pub(crate) use sql_dispatch::{sql_dispatch_stmt, sql_plan_select};
pub(crate) use sql_dml::sql_run_dml;
pub(crate) use sql_eval::{
    HIDDEN_ROWID, col_from_ordered_bytes, collect_dml_pks, eval_pred, eval_pred_sysq,
    project_output_row, render_sql_count, render_sql_rows, scalar_fn_const_row, sql_build_row,
    sql_cmp, sql_dml_op, sql_err_bytes, sql_err_bytes_e, sql_ok_bytes, sql_order_cmp, sql_pk_bytes,
    sql_rows_bytes, sql_to_col, visible_cols,
};
pub(crate) use sql_join::{sql_join_drive, sql_join_kickoff};
pub(crate) use sql_sysquery::{
    SysQuerySpec, coltype_sql_name, sysq_render_catalog, sysq_render_segment_stats,
};
pub(crate) use sql_unique::{sql_unique_drive, sql_unique_ins_start};
/// ⭐ 拆分 (2026-08): SQL 值编码/解码工具 (日期/时间/UUID/Decimal).
mod sql_encode;
use sql_encode::*;
/// 跨模块 (protocol/mysql.rs, protocol/pg.rs) 继续通过 `crate::worker::xxx` 引用.
pub(crate) use sql_encode::{
    datetime_parts, render_date, render_decimal, render_time, render_timestamp, render_uuid,
    time_parts,
};

/// ⭐ 解耦 2026-08: SQL derived table (子查询) 物化与渲染 (拆自 mod.rs).
mod worker_derived;
pub(crate) use worker_derived::{
    derived_capture_rowctx, finish_derived, sql_subq_advance, sql_subq_start,
};
/// ⭐ 解耦 2026-08: ConnState 核心方法 (拆自 mod.rs). impl 方法无需 re-export.
mod worker_conn;
/// ⭐ 解耦 2026-08: worker 主循环 + epoll IO 处理 (拆自 mod.rs).
mod worker_epoll;
pub(crate) use worker_epoll::{
    encode_pairs, process_binary_input, process_resp_input, worker_main_epoll,
};
/// ⭐ 协程化 2026-08: 协程 worker (每连接一协程 + io_uring, 替代 epoll).
mod worker_coro;
pub(crate) use worker_coro::worker_main_coro;
/// WorkerManager: 动态 worker 生命周期、目录、指标与自适应扩缩容.
mod manager;
pub(crate) use manager::spawn_worker_config;
pub use manager::{
    WorkerManager, WorkerManagerMetrics, WorkerScaleConfig, WorkerSnapshot, WorkerState,
    WorkerStats,
};
/// ⭐ 审计 P3-3: 协议分派公共层 (epoll worker 与协程 worker 共用, 消除双份 match).
mod dispatch;
pub(crate) use dispatch::{ConnDispatch, dispatch_conn_input, dispatch_conn_reply};
/// ⭐ 审计 P3-5/6: 结构化 SQL 错误码 (替代按消息文本猜 errno/SQLSTATE/status).
mod sql_error;
pub(crate) use sql_error::{SqlError, SqlErrorCode};

/// 特殊 epoll token: reply bus eventfd.
const REPLY_TOKEN: u64 = u64::MAX;
/// 特殊 epoll token: new conn inbox eventfd (如果有).
const NEW_CONN_TOKEN: u64 = u64::MAX - 1;

/// 连接使用的协议门面.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProtocolKind {
    Binary,
    Resp,
    /// ⭐ Z2: MySQL wire SQL 门面 (5434).
    Sql,
    /// ⭐ S4: PostgreSQL wire SQL 门面 (5435) — 与 Sql 共内核, 仅 framing 分流.
    Pg,
    /// ⭐ H1: HTTP/1.1 REST 门面 (6778) — KV/SQL JSON + CORS + 可观测性.
    Http,
}

pub struct WorkerConfig {
    pub worker_id: u32,
    pub inbox: Receiver<NewConn>,
    /// 新连接通知 eventfd (acceptor send 后写它, worker epoll 精确唤醒).
    pub conn_eventfd: RawFd,
    pub shard_inboxes: Vec<SharedTaskInbox>,
    pub reply_bus: SharedTaskReplyBus,
    pub default_db: String,
    pub default_table: String,
    /// 本 worker 所有连接使用的协议.
    pub protocol: ProtocolKind,
    /// KV 长度限制 (超限不进 shard, 直接回协议 error).
    pub limits: KvLimits,
    /// RESP AUTH 密码 (None = 不启用认证).
    pub auth_password: Option<String>,
    /// ⭐ D3 (分库): SELECT n → db name 翻译视图 (ShardManager resolver 镜像).
    pub db_view: std::sync::Arc<shard_manager::DbDirView>,
    /// ⭐ ORM-B2: 进程级共享路由缓存 (同数据集群的全部 SQL 门面共用一个).
    pub sql_shared: std::sync::Arc<SqlSharedRoutes>,
    /// ⭐ F83: TLS 配置 (None = 明文; Some = SQL 门面 STARTTLS 可升级).
    pub tls_config: Option<std::sync::Arc<rustls::ServerConfig>>,
    /// 外部停止信号 (WorkerManager 缩容/关闭时置位并唤醒 conn_eventfd).
    pub stop: std::sync::Arc<std::sync::atomic::AtomicBool>,
    /// worker 运行统计 (active_conns / accepted / closed / idle 时刻).
    pub stats: std::sync::Arc<WorkerStats>,
    /// 跨 worker 全局唯一连接 id 分配器 (槽位复用后避免旧回包误匹配新连接).
    pub conn_ids: std::sync::Arc<std::sync::atomic::AtomicU64>,
}

pub struct WorkerPool {
    handles: Vec<thread::JoinHandle<()>>,
}

impl WorkerPool {
    pub fn start(configs: Vec<WorkerConfig>) -> std::io::Result<Self> {
        let mut handles = Vec::with_capacity(configs.len());
        // 协程化开关在 manager::spawn_worker_config 里统一处理.
        for cfg in configs {
            let wid = cfg.worker_id;
            let join = spawn_worker_config(wid, cfg)?;
            handles.push(join);
        }
        Ok(Self { handles })
    }

    pub fn join(self) -> std::io::Result<()> {
        for h in self.handles {
            h.join()
                .map_err(|_| std::io::Error::other("worker panicked"))?;
        }
        Ok(())
    }

    /// ⭐ 共享池 (Phase 3/T3.1): join 引用 (不消费 self, 供 Drop 调用).
    pub fn join_ref(&mut self) {
        let mut handles = std::mem::take(&mut self.handles);
        for h in handles.drain(..) {
            let _ = h.join();
        }
    }
}

mod helpers;
mod runtime_helpers;
mod state;

pub(crate) use helpers::*;
pub(crate) use runtime_helpers::*;
pub(crate) use state::*;
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn binary_get_rejects_vector_and_preserves_legacy_tags() {
        let vector =
            crate::value_codec::encode_value(crate::value_codec::TAG_VEC, b"NXV1\x01\x00\x08\x00");
        assert_eq!(
            batch_result_to_response(&BatchResult::GetValue(Some(vector))),
            Response::Error(VECTOR_GET_ERROR.into())
        );

        let raw = crate::value_codec::encode_value(crate::value_codec::TAG_RAW, b"hello");
        assert_eq!(
            batch_result_to_response(&BatchResult::GetValue(Some(raw))),
            Response::Get(Some(b"hello".to_vec()))
        );
        let int = crate::value_codec::encode_i64(-42);
        assert_eq!(
            batch_result_to_response(&BatchResult::GetValue(Some(int))),
            Response::Get(Some((-42i64).to_le_bytes().to_vec()))
        );
        assert_eq!(
            batch_result_to_response(&BatchResult::GetValue(None)),
            Response::Get(None)
        );
    }
}
