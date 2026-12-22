//! RESTRICT 预检的 shard 回包处理与恢复.

use std::sync::Arc;

use super::super::{
    ConnState, SqlError, SqlErrorCode, run_dml_phase2, sql_dispatch_stmt, sql_err_bytes,
    sql_err_bytes_e,
};
use super::probe::retry_after_load;
use super::{RestrResume, RestrStage, StageKind};
use shard_manager::{BatchResult, SharedTaskInbox};
use storage::schema::TableSchema;

/// 探针/挂起回包处理 (在 handle_resp_shard_result 内命中 seq 时调).
/// 返回 true = 已消费.
#[allow(clippy::too_many_arguments)]
pub(crate) fn fk_restr_on_reply(
    conn: &mut ConnState,
    conn_id: u64,
    seq: u64,
    worker_id: u32,
    default_db: &std::sync::Arc<str>,
    db_view: &std::sync::Arc<shard_manager::DbDirView>,
    shard_inboxes: &[SharedTaskInbox],
    num_shards: usize,
    group: u32,
    result: &BatchResult,
) -> bool {
    // 快照 stage 判别 + db (避免整个 match 持有 conn 不可变借用)
    let (db, kind) = {
        let Some(st) = conn.fk_restr.get(&seq) else {
            return false;
        };
        // cleared 残留 (重放语句走了非 fk_restr_start 的规划路径) → 丢弃,
        // 勿把后续回包当探针回包消耗 (remaining 下溢 / 吞掉真回包).
        if st.cleared {
            conn.fk_restr.remove(&seq);
            return false;
        }
        let kind = match &st.stage {
            RestrStage::LoadingCatalog => StageKind::Catalog,
            RestrStage::LoadingSchema { child } => StageKind::Schema(child.clone()),
            RestrStage::Probing { .. } => StageKind::Probing,
        };
        (st.db.clone(), kind)
    };
    match kind {
        StageKind::Catalog => match result {
            BatchResult::Catalog(entries) => {
                // 补注全库 FK (与 CREATE TABLE 注册同源; register_fks 幂等去重)
                for e in entries {
                    if let Ok(s) = TableSchema::decode(&e.schema) {
                        conn.sql_shared.register_fks(&db, &e.table, &s);
                    }
                }
                conn.fk_catalog_done.insert(db.to_string());
                let resume = conn.fk_restr.remove(&seq).expect("just checked").resume;
                retry_after_load(
                    conn,
                    conn_id,
                    seq,
                    worker_id,
                    &db,
                    default_db,
                    db_view,
                    shard_inboxes,
                    num_shards,
                    resume,
                );
                true
            }
            BatchResult::Error(e) => {
                conn.fk_restr.remove(&seq);
                conn.resp_complete(seq, sql_err_bytes(conn.proto, e));
                true
            }
            _ => {
                conn.fk_restr.remove(&seq);
                conn.resp_complete(seq, sql_err_bytes(conn.proto, "unexpected catalog reply"));
                true
            }
        },
        StageKind::Schema(child) => match result {
            BatchResult::GetValue(Some(bytes)) => match TableSchema::decode(bytes) {
                Ok(s) => {
                    conn.sql_cache
                        .borrow_mut()
                        .schemas
                        .insert((db.to_string(), child.clone()), Arc::new(s));
                    let resume = conn.fk_restr.remove(&seq).expect("just checked").resume;
                    retry_after_load(
                        conn,
                        conn_id,
                        seq,
                        worker_id,
                        &db,
                        default_db,
                        db_view,
                        shard_inboxes,
                        num_shards,
                        resume,
                    );
                    true
                }
                Err(e) => {
                    conn.fk_restr.remove(&seq);
                    conn.resp_complete(seq, sql_err_bytes(conn.proto, &format!("bad schema: {e}")));
                    true
                }
            },
            BatchResult::GetValue(None) => {
                conn.fk_restr.remove(&seq);
                conn.resp_complete(
                    seq,
                    sql_err_bytes(
                        conn.proto,
                        &format!("foreign key check: table '{child}' has no schema"),
                    ),
                );
                true
            }
            BatchResult::Error(e) => {
                conn.fk_restr.remove(&seq);
                conn.resp_complete(seq, sql_err_bytes(conn.proto, e));
                true
            }
            _ => {
                conn.fk_restr.remove(&seq);
                conn.resp_complete(seq, sql_err_bytes(conn.proto, "unexpected schema reply"));
                true
            }
        },
        StageKind::Probing => {
            // 命中归属 (group = 探针序号 → refs[group])
            let hit: Option<(String, String)> = match result {
                BatchResult::ProjRows(rows) if !rows.is_empty() => {
                    let st = conn.fk_restr.get(&seq).expect("just checked");
                    match &st.stage {
                        RestrStage::Probing { refs, .. } => refs.get(group as usize).cloned(),
                        _ => None,
                    }
                }
                _ => None,
            };
            let done = {
                let st = conn.fk_restr.get_mut(&seq).expect("just checked");
                let RestrStage::Probing {
                    remaining,
                    violated,
                    error,
                    ..
                } = &mut st.stage
                else {
                    unreachable!("stage 已判定为 Probing")
                };
                if hit.is_some() && violated.is_none() {
                    *violated = hit;
                }
                if let BatchResult::Error(e) = result
                    && error.is_none()
                {
                    *error = Some(e.clone());
                }
                *remaining -= 1;
                *remaining == 0
            };
            if !done {
                return true;
            }
            // 收齐 → 判定 + 恢复
            let (violated, error) = {
                let st = conn.fk_restr.get(&seq).expect("just checked");
                let RestrStage::Probing {
                    violated, error, ..
                } = &st.stage
                else {
                    unreachable!("stage 已判定为 Probing")
                };
                (violated.clone(), error.clone())
            };
            if let Some(e) = error {
                conn.fk_restr.remove(&seq);
                conn.resp_complete(seq, sql_err_bytes(conn.proto, &e));
                return true;
            }
            if let Some((child, col)) = violated {
                conn.fk_restr.remove(&seq);
                conn.resp_complete(
                    seq,
                    sql_err_bytes_e(
                        conn.proto,
                        // ⭐ 审计 P3-5/6: 结构化错误码 — 不依赖消息文本被分类器认出.
                        &SqlError::new(
                            SqlErrorCode::FkViolation,
                            format!(
                                "foreign key violation: {child}.{col} still references the deleted row(s)"
                            ),
                        ),
                    ),
                );
                return true;
            }
            // 全净 → 放行原 DELETE
            let is_phase2 = matches!(
                conn.fk_restr.get(&seq).expect("just checked").resume,
                RestrResume::Phase2 { .. }
            );
            if is_phase2 {
                // 无重入: 消费 entry, 直接续 phase2
                let st = conn.fk_restr.remove(&seq).expect("just checked");
                let RestrResume::Phase2 {
                    pks,
                    action,
                    target,
                } = st.resume
                else {
                    unreachable!("已判定 Phase2")
                };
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
            } else {
                // Redispatch: 标记 cleared 后重放语句 — 二次进入 fk_restr_start
                // 时守卫命中 (remove + 放行), 不会再次预检形成环.
                let st = conn.fk_restr.get_mut(&seq).expect("just checked");
                st.cleared = true;
                let RestrResume::Redispatch(stmt) = &st.resume else {
                    unreachable!("已判定非 Phase2")
                };
                let stmt = stmt.clone();
                sql_dispatch_stmt(
                    conn,
                    conn_id,
                    seq,
                    worker_id,
                    &db,
                    default_db,
                    db_view,
                    shard_inboxes,
                    num_shards,
                    *stmt,
                );
            }
            true
        }
    }
}
