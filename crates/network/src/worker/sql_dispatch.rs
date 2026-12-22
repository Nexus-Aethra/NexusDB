//! SQL 语句分派 / 规划 / DML 执行.
//! 从 worker/mod.rs 拆分 (2026-08) — 核心 SQL 执行路径.
//! JOIN→sql_join.rs, UNIQUE→sql_unique.rs, 系统查询→sql_sysquery.rs.

use super::sql_dml::*;
use super::sql_join::*;
use super::sql_sysquery::*;
use super::*;

mod planner;
mod txn;
use planner::*;
pub(crate) use planner::{check_in_set_types, conds_to_scan_preds, sql_plan_select};
#[cfg(test)]
mod tests;

/// ⭐ 2026-10-17 (审计新 P1-9): 语句级 panic 隔离原语.
///
/// worker 是单线程事件循环: 任意一处 panic 会杀死线程, 拖死其上的**全部**
/// 连接 (等效全服 DoS). 在语句边界捕获: panic → 回 ERR 并断连该连接
/// (状态可能不完整, 不复用), 同 worker 的其他连接不受影响.
///
/// 这是防御性兜底 — sql_join.rs 等处的 unwrap 目前多被前置校验挡住, 但
/// 任何遗漏/未来改动触发的 panic 都不再具备全局杀伤力.
pub(crate) fn guard_stmt_panic<T>(f: impl FnOnce() -> T) -> Result<T, ()> {
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(f)).map_err(|_| ())
}

#[allow(clippy::too_many_arguments)] // 既有豁免: 协议→SQL 交接需要连接/路由/分片等 distinct 资源
pub(crate) fn sql_dispatch_stmt(
    conn: &mut ConnState,
    conn_id: u64,
    seq: u64,
    worker_id: u32,
    db: &std::sync::Arc<str>,
    default_db: &std::sync::Arc<str>,
    db_view: &std::sync::Arc<shard_manager::DbDirView>,
    shard_inboxes: &[SharedTaskInbox],
    num_shards: usize,
    stmt: SqlStmt,
) {
    // ⭐ 审计新 P1-9: panic 隔离 — 见 guard_stmt_panic 文档.
    if guard_stmt_panic(|| {
        sql_dispatch_stmt_inner(
            conn,
            conn_id,
            seq,
            worker_id,
            db,
            default_db,
            db_view,
            shard_inboxes,
            num_shards,
            stmt,
        )
    })
    .is_err()
    {
        conn.resp_complete(
            seq,
            sql_err_bytes(conn.proto, "internal error: statement execution failed"),
        );
        // 状态可能不完整 — 断连该连接, 不复用.
        conn.close_after_flush = true;
    }
}

#[allow(clippy::too_many_arguments)] // 同 sql_dispatch_stmt
fn sql_dispatch_stmt_inner(
    conn: &mut ConnState,
    conn_id: u64,
    seq: u64,
    worker_id: u32,
    db: &std::sync::Arc<str>,
    default_db: &std::sync::Arc<str>,
    db_view: &std::sync::Arc<shard_manager::DbDirView>,
    shard_inboxes: &[SharedTaskInbox],
    num_shards: usize,
    mut stmt: SqlStmt,
) {
    crate::metrics::SQL_QUERIES.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    // ⭐ 审计新 P0-3 (2026-10-16): 表限定名校验. 解析器保留 `db.tbl` 原样,
    // 在此统一处理 — 同库剥离, 跨库显式报错. 修复前解析器静默剥离库名,
    // `USE app; SELECT * FROM otherdb.users` 会按当前库解析: 读返回错误库
    // 数据, 写污染当前库, 无日志无指标.
    if let Err(e) = crate::worker::sql_dbqual::normalize_stmt_tables(&mut stmt, db.as_ref(), &|q| {
        q == default_db.as_ref() || db_view.id_of(q).is_some()
    }) {
        conn.resp_complete(seq, sql_err_bytes(conn.proto, &e));
        return;
    }
    // ⭐ ORM-B2: DDL epoch 检查 — DROP/重建后本 worker 陈旧 schema 缓存整体
    // 失效 (一次 relaxed load 热路径; DDL 低频, 全量清空重拉可接受)
    {
        let ep = conn
            .sql_shared
            .ddl_epoch
            .load(std::sync::atomic::Ordering::Acquire);
        let mut cache = conn.sql_cache.borrow_mut();
        if cache.local_epoch != ep {
            cache.schemas.clear();
            cache.local_epoch = ep;
        }
    }
    if matches!(
        &stmt,
        SqlStmt::Begin { .. }
            | SqlStmt::SetTransaction { .. }
            | SqlStmt::Rollback
            | SqlStmt::RollbackTo { .. }
            | SqlStmt::Commit
            | SqlStmt::Savepoint { .. }
            | SqlStmt::Release { .. }
    ) {
        txn::dispatch_txn_stmt(
            conn,
            conn_id,
            seq,
            worker_id,
            shard_inboxes,
            num_shards,
            stmt,
        );
        return;
    }
    if conn.txn_failed {
        conn.resp_complete(
            seq,
            sql_err_bytes(
                conn.proto,
                "current transaction is aborted, commands ignored until end of transaction block",
            ),
        );
        return;
    }
    match stmt {
        // ⭐ v2 (F62): READ ONLY 事务拒写 (25006)
        SqlStmt::Insert { .. } | SqlStmt::Update { .. } | SqlStmt::Delete { .. }
            if conn.txn.as_ref().is_some_and(|t| t.read_only) =>
        {
            conn.resp_complete(
                seq,
                sql_err_bytes(
                    conn.proto,
                    "cannot execute write statement in a read-only transaction",
                ),
            );
        }
        // ⭐ 事务 v1 (F61): DDL 在事务中拒绝 (避免与 2PC 交叉)
        SqlStmt::CreateTable { .. }
        | SqlStmt::DropTable { .. }
        | SqlStmt::AlterTable { .. }
        | SqlStmt::SetRespRowAdapter { .. }
            if conn.txn.is_some() =>
        {
            conn.resp_complete(
                seq,
                sql_err_bytes(conn.proto, "DDL is not allowed inside a transaction"),
            );
        }
        // ⭐ 2026-10-17 (审计 P2): 独立 CREATE INDEX 显式报错.
        // 旧实现吞掉返回 OK — 客户端以为索引已建, 实际查询计划毫无变化
        // (静默降级). 表内联索引 (CREATE TABLE ... INDEX(col)) 本就支持,
        // 这里明确指引, 绝不静默.
        SqlStmt::CreateIndex { .. } => {
            conn.resp_complete(
                seq,
                sql_err_bytes(
                    conn.proto,
                    "standalone CREATE INDEX is not supported;                      declare indexes inline: CREATE TABLE t (..., INDEX(col))",
                ),
            );
        }
        // ⭐ compat: PG 专有 DDL 吞掉 (EXTENSION/FUNCTION/TRIGGER/SEQUENCE/DROP TRIGGER/INDEX)
        SqlStmt::DdlStub => {
            conn.resp_complete(seq, sql_ok_bytes(conn.proto, 0));
        }
        // ⭐ S3: 工具命令 (worker 本地, 零任务)
        SqlStmt::SetStub => {
            conn.resp_complete(seq, sql_ok_bytes(conn.proto, 0));
        }
        SqlStmt::VersionStub => {
            let ver: &[u8] = if conn.proto == ProtocolKind::Pg {
                b"PostgreSQL 16.0 (NexusDB)"
            } else {
                b"8.0.35-NexusDB"
            };
            let bin = conn.mysql_binary.remove(&seq);
            conn.resp_complete(
                seq,
                sql_rows_bytes(
                    conn.proto,
                    bin,
                    &[("version()", ColType::Str)],
                    &[vec![ColValue::Bytes(ver.to_vec())]],
                ),
            );
        }
        // ⭐ S5: SELECT DATABASE() — 当前库名单行
        SqlStmt::DatabaseStub => {
            let bin = conn.mysql_binary.remove(&seq);
            conn.resp_complete(
                seq,
                sql_rows_bytes(
                    conn.proto,
                    bin,
                    &[("DATABASE()", ColType::Str)],
                    &[vec![ColValue::Bytes(db.as_bytes().to_vec())]],
                ),
            );
        }
        // ⭐ compat: SELECT NOW() — 无 FROM 标量函数投影 (常量单行)
        SqlStmt::ScalarSelect { items } => {
            let bin = conn.mysql_binary.remove(&seq);
            match scalar_fn_const_row(&items) {
                Ok((cref, row)) => {
                    let cols: Vec<(&str, ColType)> =
                        cref.iter().map(|(n, t)| (n.as_str(), *t)).collect();
                    conn.resp_complete(seq, sql_rows_bytes(conn.proto, bin, &cols, &[row]))
                }
                Err(e) => conn.resp_complete(seq, sql_err_bytes(conn.proto, &e)),
            }
        }
        // ⭐ F66: `SELECT @@var` 系统变量 — 回合理值单行 (SQLAlchemy 初始化)
        SqlStmt::SystemVarStub { vars } => {
            let bin = conn.mysql_binary.remove(&seq);
            let vals: Vec<(String, String)> = vars
                .iter()
                .map(|v| {
                    let key = v.rsplit('.').next().unwrap_or(v).to_ascii_lowercase();
                    let val = match key.as_str() {
                        // ⭐ 审计 P3 (2026-10-17): 按本连接**实际**隔离级别回答.
                        // 旧实现恒返 "READ-COMMITTED" — 客户端 (ORM/驱动) 在
                        // SERIALIZABLE 事务里读到错误等级, 可能据此做错误的重试/
                        // 缓存决策. 无事务时按会话默认 (RC).
                        "transaction_isolation" | "tx_isolation" => match conn.txn.as_ref() {
                            // 四级 SQL 隔离级别在本实现归并为两档 (见 ast::TxnIso):
                            // RU/RR 分别归并到 RC/Serializable, 故这里按实际档位回答.
                            Some(t) => match t.iso {
                                sql::TxnIso::Serializable => "SERIALIZABLE",
                                sql::TxnIso::ReadCommitted => "READ-COMMITTED",
                            },
                            None => "READ-COMMITTED",
                        },
                        "version" => "8.0.0-nexusdb",
                        "version_comment" => "NexusDB",
                        "sql_mode" => "",
                        "lower_case_table_names" => "0",
                        "autocommit" => "1",
                        "max_allowed_packet" => "16777216",
                        "character_set_client"
                        | "character_set_connection"
                        | "character_set_results" => "utf8mb4",
                        _ => "",
                    };
                    (format!("@@{v}"), val.to_string())
                })
                .collect();
            let cols: Vec<(&str, ColType)> = vals
                .iter()
                .map(|(n, _)| (n.as_str(), ColType::Str))
                .collect();
            let row: Vec<ColValue> = vals
                .iter()
                .map(|(_, val)| ColValue::Bytes(val.as_bytes().to_vec()))
                .collect();
            conn.resp_complete(seq, sql_rows_bytes(conn.proto, bin, &cols, &[row]));
        }
        // ⭐ F66: 系统表查询 (information_schema / pg_catalog 虚拟表)
        SqlStmt::SystemQuery {
            catalog,
            table,
            cols,
            conds,
            order,
            limit,
            offset,
            ..
        } => {
            let spec = SysQuerySpec {
                catalog,
                table,
                cols,
                conds,
                order,
                limit,
                offset,
                exists: false,
            };
            // Segment store 观测表 (需全 shard 广播聚合, 不是单 shard catalog).
            if is_segment_stats_spec(&spec) {
                start_segment_stats_query(
                    conn,
                    conn_id,
                    seq,
                    worker_id,
                    db,
                    shard_inboxes,
                    num_shards,
                    spec,
                );
            } else if spec.needs_catalog() {
                // 纯 db 列表的虚拟表 (schemata / pg_namespace) → 零任务直接合成;
                // 需表/列元数据的 → 发 CatalogDump 挂起
                conn.sql_sysq.insert(seq, spec);
                let op = BatchOp::CatalogDump { db: db.clone() };
                let sid = hash_route_key(db, "", &[], num_shards);
                push_task_grouped(conn_id, seq, worker_id, sid as u32, sid, op, shard_inboxes);
            } else {
                let mut dbs: Vec<(String, u16)> = db_view
                    .all_with_page_size()
                    .into_iter()
                    .map(|(name, page_size)| (name.to_string(), page_size))
                    .collect();
                // default 库隐式不入 resolver — 补入 (旧 8B DB 默认 16 KiB).
                if !dbs.iter().any(|(d, _)| d.as_str() == default_db.as_ref()) {
                    dbs.push((default_db.to_string(), storage::TABLE_DEFAULT_PAGE_SIZE));
                }
                let bin = conn.mysql_binary.remove(&seq);
                let bytes = sysq_render_dblist(conn.proto, bin, &spec, &dbs);
                conn.resp_complete(seq, bytes);
            }
        }
        // ⭐ PG 兼容: SELECT EXISTS (SELECT ...) — 内层转系统查询 exists 判定
        SqlStmt::ExistsStub { inner } => match *inner {
            SqlStmt::SystemQuery {
                catalog,
                table,
                cols,
                conds,
                order,
                limit,
                offset,
                ..
            } => {
                let spec = SysQuerySpec {
                    catalog,
                    table,
                    cols,
                    conds,
                    order,
                    limit,
                    offset,
                    exists: true,
                };
                if is_segment_stats_spec(&spec) {
                    start_segment_stats_query(
                        conn,
                        conn_id,
                        seq,
                        worker_id,
                        db,
                        shard_inboxes,
                        num_shards,
                        spec,
                    );
                } else if spec.needs_catalog() {
                    conn.sql_sysq.insert(seq, spec);
                    let op = BatchOp::CatalogDump { db: db.clone() };
                    let sid = hash_route_key(db, "", &[], num_shards);
                    push_task_grouped(conn_id, seq, worker_id, sid as u32, sid, op, shard_inboxes);
                } else {
                    let mut dbs: Vec<(String, u16)> = db_view
                        .all_with_page_size()
                        .into_iter()
                        .map(|(name, page_size)| (name.to_string(), page_size))
                        .collect();
                    if !dbs.iter().any(|(d, _)| d.as_str() == default_db.as_ref()) {
                        dbs.push((default_db.to_string(), storage::TABLE_DEFAULT_PAGE_SIZE));
                    }
                    let bin = conn.mysql_binary.remove(&seq);
                    let bytes = sysq_render_dblist(conn.proto, bin, &spec, &dbs);
                    conn.resp_complete(seq, bytes);
                }
            }
            _ => {
                conn.resp_complete(
                    seq,
                    sql_err_bytes(
                        conn.proto,
                        "EXISTS over non-system query not supported (v1)",
                    ),
                );
            }
        },
        SqlStmt::Use { db: name } => {
            // 校验存在 (default 库隐式不入 resolver, 特判)
            if name.as_str() == default_db.as_ref() || db_view.id_of(&name).is_some() {
                conn.current_db = std::sync::Arc::from(name.as_str());
                conn.resp_complete(seq, sql_ok_bytes(conn.proto, 0));
            } else {
                conn.resp_complete(
                    seq,
                    sql_err_bytes(conn.proto, &format!("Unknown database '{name}'")),
                );
            }
        }
        // ⭐ PG 兼容: CREATE DATABASE — 集群控制面 2PC 建库 (同步低频)
        SqlStmt::CreateDb { name, page_size } => match conn.sql_shared.cluster_ctl() {
            Some(mgr) => match match page_size {
                Some(page_size) => mgr.create_db_with_page_size(&name, page_size),
                None => mgr.create_db(&name),
            } {
                Ok(()) => conn.resp_complete(seq, sql_ok_bytes(conn.proto, 0)),
                Err(e) => conn.resp_complete(
                    seq,
                    sql_err_bytes(
                        conn.proto,
                        &format!("database \"{name}\" create failed: {e}"),
                    ),
                ),
            },
            None => {
                conn.resp_complete(
                    seq,
                    sql_err_bytes(
                        conn.proto,
                        "cluster control plane not available (CREATE DATABASE)",
                    ),
                );
            }
        },
        SqlStmt::CreateTable {
            table,
            schema,
            if_not_exists,
            page_size,
        } => {
            // ⭐ IF NOT EXISTS: 表已存在 → 静默跳过 (直接 OK, 不广播)
            if if_not_exists {
                let key = (db.to_string(), table.clone());
                if conn.sql_cache.borrow().schemas.contains_key(&key) {
                    conn.resp_complete(seq, sql_ok_bytes(conn.proto, 0));
                    return;
                }
            }
            let bytes = schema.encode();
            let table_arc: std::sync::Arc<str> = std::sync::Arc::from(table.as_str());
            conn.sql_ddl_agg.insert(
                seq,
                SqlDdlAgg {
                    remaining: num_shards,
                    error: None,
                    key: (db.to_string(), table),
                    schema: std::sync::Arc::new(schema),
                    alter: false,
                },
            );
            // 数据面广播 (worker 不持控制面); shard 端惰性建表 + set_schema 幂等
            for sid in 0..num_shards {
                let op = BatchOp::SetSchemaOp {
                    db: db.clone(),
                    table: table_arc.clone(),
                    bytes: bytes.clone(),
                    page_size,
                };
                push_task_grouped(conn_id, seq, worker_id, sid as u32, sid, op, shard_inboxes);
            }
        }
        SqlStmt::Insert { ref table, .. }
        | SqlStmt::Select { ref table, .. }
        | SqlStmt::Delete { ref table, .. }
        | SqlStmt::Update { ref table, .. }
        | SqlStmt::AlterTable { ref table, .. }
        | SqlStmt::SetRespRowAdapter { ref table, .. }
        | SqlStmt::Describe { ref table } => {
            // ⭐ F71: WHERE 子查询 — 先顺序跑内层折叠, 完后重跑外层 (仅 Select/Delete/Update)
            if matches!(
                stmt,
                SqlStmt::Select { .. } | SqlStmt::Delete { .. } | SqlStmt::Update { .. }
            ) && sql_subq_start(
                conn,
                conn_id,
                seq,
                worker_id,
                db,
                default_db,
                db_view,
                shard_inboxes,
                num_shards,
                &stmt,
            ) {
                return;
            }
            let key = (db.to_string(), table.clone());
            // ⭐ W1: worker 级共享缓存 (borrow 局部化: 取 Arc 即还)
            let cached = conn.sql_cache.borrow().schemas.get(&key).cloned();
            if let Some(schema) = cached {
                sql_run_dml(
                    conn,
                    conn_id,
                    seq,
                    worker_id,
                    db,
                    shard_inboxes,
                    num_shards,
                    schema,
                    stmt,
                );
            } else {
                // schema miss: 挂起语句, 先拉 schema (GetSchemaOp 定向单 shard)
                let table_arc: std::sync::Arc<str> = std::sync::Arc::from(table.as_str());
                let table_name = table.clone();
                conn.sql_pending.insert(
                    seq,
                    PendingSql {
                        stmt,
                        db: db.clone(),
                        table: table_name,
                    },
                );
                let op = BatchOp::GetSchemaOp {
                    db: db.clone(),
                    table: table_arc,
                };
                push_task(conn, conn_id, seq, worker_id, op, shard_inboxes, num_shards);
            }
        }
        // ⭐ F67 (JOIN): 两表 hash join — 建 ctx → 补 schema/gather 顺序启动
        SqlStmt::SelectJoin {
            from,
            from_inner,
            joins,
            items,
            conds,
            order,
            limit,
            offset,
            ..
        } => {
            // ⭐ F75: 首表为派生表 → 先物化内层 (同 seq 完成点拦截), 完后 finish_derived 建 JOIN
            if let Some(inner) = from_inner {
                if !matches!(*inner, SqlStmt::Select { .. }) {
                    conn.resp_complete(
                        seq,
                        sql_err_bytes(
                            conn.proto,
                            "derived-table inner must be a simple SELECT (v1)",
                        ),
                    );
                    return;
                }
                if let Some(p) = stmt_where_conds(&inner) {
                    let mut nested = Vec::new();
                    collect_pred_subq(p, &mut nested);
                    if !nested.is_empty() {
                        conn.resp_complete(
                            seq,
                            sql_err_bytes(
                                conn.proto,
                                "subquery inside derived table not supported (v1)",
                            ),
                        );
                        return;
                    }
                }
                let join_stmt = SqlStmt::SelectJoin {
                    from,
                    from_inner: None,
                    joins,
                    items,
                    conds,
                    order,
                    limit,
                    offset,
                    limit_param: None,
                    offset_param: None,
                };
                conn.sql_derived.insert(
                    seq,
                    DerivedCtx::JoinFrom {
                        db: db.clone(),
                        join_stmt,
                    },
                );
                sql_dispatch_stmt(
                    conn,
                    conn_id,
                    seq,
                    worker_id,
                    db,
                    default_db,
                    db_view,
                    shard_inboxes,
                    num_shards,
                    *inner,
                );
                return;
            }
            // 构建 tables 列表 (from + 各 join.table); schema 命中缓存则填
            let mut tables: Vec<JoinTable> = Vec::with_capacity(joins.len() + 1);
            for tr in std::iter::once(&from).chain(joins.iter().map(|j| &j.table)) {
                let schema = conn
                    .sql_cache
                    .borrow()
                    .schemas
                    .get(&(db.to_string(), tr.table.clone()))
                    .cloned();
                tables.push(JoinTable {
                    table: std::sync::Arc::from(tr.table.as_str()),
                    alias: tr.alias.clone(),
                    schema,
                    proj: Vec::new(),
                    rows: Vec::new(),
                    prefilled: false,
                });
            }
            let ctx = SqlJoinCtx {
                db: db.clone(),
                tables,
                joins,
                items,
                conds,
                order,
                limit,
                offset,
                phase: JoinPhase::Gather(0),
                remaining: 0,
                swapped: false,
                gather_order: Vec::new(),
                est_phase: 0,
                est_rows: [0, 0],
                join_distinct: Vec::new(),
                join_ranges: Vec::new(),
            };
            conn.sql_join.insert(seq, ctx);
            sql_join_kickoff(conn, conn_id, seq, worker_id, shard_inboxes, num_shards);
        }
        // ⭐ F72: FROM 派生表 — 内层先物化 (同 seq 完成点拦截), 完后 finish_derived
        // 在 worker 内存执行外层 (过滤/投影/排序/截断; 不下推 shard)
        SqlStmt::SelectDerived {
            inner,
            alias,
            items,
            conds,
            order,
            limit,
            offset,
            ..
        } => {
            // v1: 内层仅单表 SELECT (非 JOIN/系统表) — 否则绕过完成点拦截
            if !matches!(*inner, SqlStmt::Select { .. }) {
                conn.resp_complete(
                    seq,
                    sql_err_bytes(
                        conn.proto,
                        "derived-table inner must be a simple SELECT (v1)",
                    ),
                );
                return;
            }
            // v1: 内层不得再带 WHERE 子查询 (双层编排留后)
            if let Some(p) = stmt_where_conds(&inner) {
                let mut nested = Vec::new();
                collect_pred_subq(p, &mut nested);
                if !nested.is_empty() {
                    conn.resp_complete(
                        seq,
                        sql_err_bytes(
                            conn.proto,
                            "subquery inside derived table not supported (v1)",
                        ),
                    );
                    return;
                }
            }
            conn.sql_derived.insert(
                seq,
                DerivedCtx::Standalone {
                    alias,
                    items,
                    conds,
                    order,
                    limit,
                    offset,
                },
            );
            sql_dispatch_stmt(
                conn,
                conn_id,
                seq,
                worker_id,
                db,
                default_db,
                db_view,
                shard_inboxes,
                num_shards,
                *inner,
            );
        }
        // ⭐ S1: DROP TABLE — 无需 schema, 数据面广播删表
        SqlStmt::DropTable { table } => {
            conn.sql_dml_agg.insert(
                seq,
                SqlDmlAgg {
                    remaining: num_shards,
                    affected: 0,
                    error: None,
                    drop_key: Some((db.to_string(), table.clone())),
                },
            );
            let table_arc: std::sync::Arc<str> = std::sync::Arc::from(table.as_str());
            for sid in 0..num_shards {
                let op = BatchOp::DropTableOp {
                    db: db.clone(),
                    table: table_arc.clone(),
                };
                push_task_grouped(conn_id, seq, worker_id, sid as u32, sid, op, shard_inboxes);
            }
        }
        _ => unreachable!("transaction-control statements were pre-dispatched"),
    }
}
