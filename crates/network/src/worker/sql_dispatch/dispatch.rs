//! SQL 语句分类路由与 panic 隔离后的执行分派.

use super::super::*;
use super::{ddl, dml, join, local, sysq, txn};

#[allow(clippy::too_many_arguments)] // 同 sql_dispatch_stmt
pub(super) fn sql_dispatch_stmt_inner(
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
        stmt @ (SqlStmt::CreateIndex { .. }
        | SqlStmt::DdlStub
        | SqlStmt::SetStub
        | SqlStmt::VersionStub
        | SqlStmt::DatabaseStub
        | SqlStmt::ScalarSelect { .. }
        | SqlStmt::SystemVarStub { .. }
        | SqlStmt::Use { .. }
        | SqlStmt::CreateDb { .. }) => {
            local::dispatch_local(conn, seq, db, default_db, db_view, stmt);
        }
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
            sysq::dispatch_system_query(
                conn,
                conn_id,
                seq,
                worker_id,
                db,
                default_db,
                db_view,
                shard_inboxes,
                num_shards,
                catalog,
                table,
                cols,
                conds,
                order,
                limit,
                offset,
            );
        }
        SqlStmt::ExistsStub { inner } => {
            sysq::dispatch_exists_stub(
                conn,
                conn_id,
                seq,
                worker_id,
                db,
                default_db,
                db_view,
                shard_inboxes,
                num_shards,
                inner,
            );
        }
        SqlStmt::CreateTable {
            table,
            schema,
            if_not_exists,
            page_size,
        } => {
            ddl::dispatch_create_table(
                conn,
                conn_id,
                seq,
                worker_id,
                db,
                shard_inboxes,
                num_shards,
                table,
                schema,
                if_not_exists,
                page_size,
            );
        }
        SqlStmt::Insert { ref table, .. }
        | SqlStmt::Select { ref table, .. }
        | SqlStmt::Delete { ref table, .. }
        | SqlStmt::Update { ref table, .. }
        | SqlStmt::AlterTable { ref table, .. }
        | SqlStmt::SetRespRowAdapter { ref table, .. }
        | SqlStmt::Describe { ref table } => {
            let table = table.clone();
            dml::dispatch_table_stmt(
                conn,
                conn_id,
                seq,
                worker_id,
                db,
                default_db,
                db_view,
                shard_inboxes,
                num_shards,
                table,
                stmt,
            );
        }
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
            join::dispatch_select_join(
                conn,
                conn_id,
                seq,
                worker_id,
                db,
                default_db,
                db_view,
                shard_inboxes,
                num_shards,
                from,
                from_inner,
                joins,
                items,
                conds,
                order,
                limit,
                offset,
            );
        }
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
            join::dispatch_select_derived(
                conn,
                conn_id,
                seq,
                worker_id,
                db,
                default_db,
                db_view,
                shard_inboxes,
                num_shards,
                inner,
                alias,
                items,
                conds,
                order,
                limit,
                offset,
            );
        }
        SqlStmt::DropTable { table } => {
            ddl::dispatch_drop_table(
                conn,
                conn_id,
                seq,
                worker_id,
                db,
                shard_inboxes,
                num_shards,
                table,
            );
        }
        _ => unreachable!("transaction-control statements were pre-dispatched"),
    }
}
