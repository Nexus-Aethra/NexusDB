//! RESTRICT 预检的探针规划与挂起重试.

use std::sync::Arc;

use super::super::{
    ConnState, col_from_ordered_bytes, push_task_grouped, run_dml_phase2, sql_dispatch_stmt,
    sql_err_bytes,
};
use super::{FkRestrSt, RestrResume, RestrStage, fk_restr_start, parent_pk_ty};
use crate::protocol::sql::SqlStmt;
use shard_manager::{BatchOp, PredOp, ScanPred, SharedTaskInbox};
use storage::row::ColValue;

/// 探针规格: (group 序号, 谓词, 子表, 投影列号).
type ProbeSpec = (u32, ScanPred, Arc<str>, u16);

/// 在 schema 缓存借用内解析全部探针.
/// 错误以 String 带出 — 调用方在借用外回复 (避免借用冲突).
fn resolve_probes(
    conn: &ConnState,
    db: &str,
    refs: &[(String, String)],
    pk_vals: &[ColValue],
) -> Result<Vec<ProbeSpec>, String> {
    let cache = conn.sql_cache.borrow();
    let mut out = Vec::with_capacity(refs.len());
    for (i, (child, col)) in refs.iter().enumerate() {
        let Some(child_schema) = cache.schemas.get(&(db.to_string(), child.clone())) else {
            return Err(format!("foreign key check: schema of '{child}' not loaded"));
        };
        let Some(cidx) = child_schema.columns.iter().position(|c| &c.name == col) else {
            return Err(format!(
                "foreign key check: column '{child}.{col}' not found"
            ));
        };
        out.push((
            i as u32,
            ScanPred {
                col: cidx as u16,
                op: PredOp::In,
                val: ColValue::Null,
                set: pk_vals.to_vec(),
            },
            Arc::from(child.as_str()),
            cidx as u16,
        ));
    }
    Ok(out)
}

/// 全部就绪 → 广播探针, 进入 Probing.
#[allow(clippy::too_many_arguments)]
pub(super) fn start_probes(
    conn: &mut ConnState,
    conn_id: u64,
    seq: u64,
    worker_id: u32,
    db: &std::sync::Arc<str>,
    shard_inboxes: &[SharedTaskInbox],
    num_shards: usize,
    refs: Vec<(String, String)>,
    pks: &[Vec<u8>],
    resume: RestrResume,
) -> bool {
    let Some(pk_ty) = parent_pk_ty(conn, db, &resume_table(&resume)) else {
        conn.resp_complete(
            seq,
            sql_err_bytes(conn.proto, "foreign key check: parent schema missing"),
        );
        return true;
    };
    let pk_vals: Vec<ColValue> = pks
        .iter()
        .filter_map(|e| col_from_ordered_bytes(pk_ty, e))
        .collect();
    if pk_vals.len() != pks.len() {
        conn.resp_complete(
            seq,
            sql_err_bytes(conn.proto, "foreign key check: bad parent pk encoding"),
        );
        return true;
    }
    let probes = match resolve_probes(conn, db, &refs, &pk_vals) {
        Ok(p) => p,
        Err(e) => {
            conn.resp_complete(seq, sql_err_bytes(conn.proto, &e));
            return true;
        }
    };
    for (group, pred, child, cidx) in probes {
        for sid in 0..num_shards {
            let op = BatchOp::ScanFiltered {
                db: db.clone(),
                table: child.clone(),
                preds: vec![pred.clone()],
                proj: vec![cidx],
                index_hint: None,
                key_set_hint: None,
                limit: 1,
            };
            push_task_grouped(conn_id, seq, worker_id, group, sid, op, shard_inboxes);
        }
    }
    conn.fk_restr.insert(
        seq,
        FkRestrSt {
            db: db.clone(),
            resume,
            stage: RestrStage::Probing {
                remaining: refs.len() * num_shards,
                refs,
                violated: None,
                error: None,
            },
            cleared: false,
        },
    );
    true
}

/// resume 归属的父表名 (取 pk 类型 / 重试用).
fn resume_table(resume: &RestrResume) -> String {
    match resume {
        RestrResume::Redispatch(stmt) => match stmt.as_ref() {
            SqlStmt::Delete { table, .. } => table.clone(),
            _ => String::new(),
        },
        RestrResume::Phase2 { target, .. } => target.1.clone(),
    }
}

/// 挂起 (拉 schema / catalog 补注) 完成后的重试: Redispatch 重放语句 (重新
/// 规划自然带出 pks); Phase2 带 pks 重开预检.
#[allow(clippy::too_many_arguments)]
pub(super) fn retry_after_load(
    conn: &mut ConnState,
    conn_id: u64,
    seq: u64,
    worker_id: u32,
    db: &std::sync::Arc<str>,
    default_db: &std::sync::Arc<str>,
    db_view: &std::sync::Arc<shard_manager::DbDirView>,
    shard_inboxes: &[SharedTaskInbox],
    num_shards: usize,
    resume: RestrResume,
) {
    match resume {
        RestrResume::Redispatch(stmt) => {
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
                *stmt,
            );
        }
        RestrResume::Phase2 {
            pks,
            action,
            target,
        } => {
            let entered = fk_restr_start(
                conn,
                conn_id,
                seq,
                worker_id,
                db,
                shard_inboxes,
                num_shards,
                &target.1,
                &pks,
                RestrResume::Phase2 {
                    pks: pks.clone(),
                    action: action.clone(),
                    target: target.clone(),
                },
            );
            if !entered {
                run_dml_phase2(
                    conn,
                    conn_id,
                    seq,
                    worker_id,
                    default_db,
                    db_view,
                    shard_inboxes,
                    num_shards,
                    pks,
                    action,
                    target,
                );
            }
        }
    }
}
