//! ⭐ PG 兼容 (引用完整性, 审计 P1-4): 父表 DELETE 前置 RESTRICT 预检 (worker 侧).
//!
//! 背景: 外键检查原本只覆盖 INSERT (sql_fk.rs). 父表 DELETE 时, 非 CASCADE
//! 引用 (默认 RESTRICT/NO ACTION) 无任何检查 — 修复前实测两种坏行为:
//! ① 同进程建表后删父行: cascade_kickoff 对 NoAction 引用空转, 根 DELETE
//!    回复被永久延迟 → 客户端挂死; ② 重启后 (incoming_fks 空): 静默删父行
//!    留孤儿. (UPDATE 无需覆盖: PK 列不可更新 — sql_dml.rs 硬拒, 子行引用
//!    的是 pk 值, 非 pk 列更新不影响引用.)
//!
//! 设计: 镜像 INSERT 预检 (sql_fk.rs) 的延迟写模式 —
//!   1. DELETE 求出被删 pks 后 (PkGet 路径即时 / 两阶段路径 phase1 收齐后),
//!      查进程级反向索引 incoming_fks, 过滤 NoAction 引用;
//!   2. 对每个引用表广播 ScanFiltered{fk_col IN (父 pk 值), limit=1} 探针
//!      (group = 引用表序号, 回包据此归属);
//!   3. 任一 shard 回 ≥1 行 → 报错 (父子行均不动); 全净 → 放行原 DELETE.
//!
//! 健壮性 (拒绝静默跳过 — 审计"静默降级"原则):
//! - 子表 schema 未缓存 (多 worker / 重启后首次) → GetSchemaOp 挂起加载后重试;
//! - 本 worker 未 catalog 补注过该 db → CatalogDump 一次性补注全部 FK 后重试
//!   (incoming_fks 是进程级注册表, 重启后为空 — 与 CASCADE 同源同补).

use std::sync::Arc;

use super::{ConnState, SqlDmlAction, push_task};
use crate::protocol::sql::SqlStmt;
use shard_manager::{BatchOp, SharedTaskInbox};
use storage::schema::{ColType, FkAction};

/// 单语句 RESTRICT 引用表数上限 (护栏: 防广播风暴).
pub(crate) const FK_RESTRICT_MAX_REFS: usize = 64;
/// 单语句被删 pk 数上限 (对齐 SUBQ_IN_MAX; 超出提示分批删).
pub(crate) const FK_RESTRICT_MAX_PKS: usize = 65536;

/// 预检恢复方式 (检查通过后如何继续原 DELETE).
pub(crate) enum RestrResume {
    /// 重放原 DELETE 语句 (PkGet 路径; 二次进入时 cleared 放行).
    /// Box: SqlStmt 是最大 variant, 不装箱会让 RestrStage 体积膨胀.
    Redispatch(Box<SqlStmt>),
    /// 直接续两阶段 phase2 (pks 已收齐, 无需重扫).
    Phase2 {
        pks: Vec<Vec<u8>>,
        action: SqlDmlAction,
        target: (Arc<str>, String),
    },
}

/// 预检状态机阶段.
enum RestrStage {
    /// 正在拉子表 schema (GetSchemaOp 挂起; child = 子表名).
    LoadingSchema { child: String },
    /// 正在补注全库 FK (CatalogDump 挂起).
    LoadingCatalog,
    /// 探针广播中: remaining = 待回包数; refs = group 序号 → (子表, 引用列).
    Probing {
        remaining: usize,
        refs: Vec<(String, String)>,
        violated: Option<(String, String)>,
        error: Option<String>,
    },
}

/// on_reply 的 stage 判别快照 (避免 match 期间持有 conn 借用).
enum StageKind {
    Catalog,
    Schema(String),
    Probing,
}

/// RESTRICT 预检状态 (seq →).
pub(crate) struct FkRestrSt {
    /// 语句所属 db (回包路由处只有 default_db, 存一份准的).
    db: std::sync::Arc<str>,
    resume: RestrResume,
    stage: RestrStage,
    /// 已通过检查 (重入放行标记, 防重复预检).
    cleared: bool,
}

/// 父表 schema 的 pk 列类型 (探针值编码用).
fn parent_pk_ty(conn: &ConnState, db: &str, table: &str) -> Option<ColType> {
    conn.sql_cache
        .borrow()
        .schemas
        .get(&(db.to_string(), table.to_string()))
        .map(|s| s.columns[s.pk_col as usize].ty)
}

/// 尝试启动 RESTRICT 预检. 返回 `true` = 已进入预检 (DELETE 延迟, 不回包);
/// `false` = 无需检查 (无 NoAction 引用 / 已 cleared 重入), 调用方按原路径继续.
#[allow(clippy::too_many_arguments)]
pub(crate) fn fk_restr_start(
    conn: &mut ConnState,
    conn_id: u64,
    seq: u64,
    worker_id: u32,
    db: &std::sync::Arc<str>,
    shard_inboxes: &[SharedTaskInbox],
    num_shards: usize,
    table: &str,
    pks: &[Vec<u8>],
    resume: RestrResume,
) -> bool {
    // 重入放行: 预检通过的 DELETE 重放时直接进原路径
    if let Some(st) = conn.fk_restr.get(&seq) {
        if st.cleared {
            conn.fk_restr.remove(&seq);
            return false;
        }
        // 已有未完成预检 (不应发生 — 同 seq 不会重入) → 保持延迟, 由在途
        // 探针完成后恢复, 避免双预检并发把 remaining 算重.
        return true;
    }
    // 反向索引: 只关心 NoAction (RESTRICT/NO ACTION) 引用; CASCADE/SetNull
    // 由父行删完后的 cascade_kickoff 处理.
    let mut refs: Vec<(String, String)> = conn
        .sql_shared
        .incoming_fks(db, table)
        .into_iter()
        .filter(|r| r.action == FkAction::NoAction)
        .map(|r| (r.table, r.col))
        .collect();
    refs.sort();
    refs.dedup();
    if refs.is_empty() {
        // incoming_fks 是进程级注册表 (CREATE TABLE 时注册); 本 worker 可能
        // 从未见过建表 (重启 / 多 worker) → 先 catalog 补注再判断.
        if !conn.fk_catalog_done.contains(db.as_ref()) {
            conn.fk_restr.insert(
                seq,
                FkRestrSt {
                    db: db.clone(),
                    resume,
                    stage: RestrStage::LoadingCatalog,
                    cleared: false,
                },
            );
            let op = BatchOp::CatalogDump { db: db.clone() };
            push_task(conn, conn_id, seq, worker_id, op, shard_inboxes, num_shards);
            return true;
        }
        return false;
    }
    if refs.len() > FK_RESTRICT_MAX_REFS {
        conn.resp_complete(
            seq,
            super::sql_err_bytes(
                conn.proto,
                &format!(
                    "too many referencing tables ({}) for foreign key check (max {FK_RESTRICT_MAX_REFS})",
                    refs.len()
                ),
            ),
        );
        return true;
    }
    if pks.len() > FK_RESTRICT_MAX_PKS {
        conn.resp_complete(
            seq,
            super::sql_err_bytes(
                conn.proto,
                &format!(
                    "too many rows ({}) for foreign key check (max {FK_RESTRICT_MAX_PKS}); delete in batches",
                    pks.len()
                ),
            ),
        );
        return true;
    }
    // 子表 schema 必须都在本 worker 缓存 (取引用列列号) — 缺失则挂起拉取
    {
        let cache = conn.sql_cache.borrow();
        for (child, _) in &refs {
            if !cache.schemas.contains_key(&(db.to_string(), child.clone())) {
                drop(cache);
                conn.fk_restr.insert(
                    seq,
                    FkRestrSt {
                        db: db.clone(),
                        resume,
                        stage: RestrStage::LoadingSchema {
                            child: child.clone(),
                        },
                        cleared: false,
                    },
                );
                let op = BatchOp::GetSchemaOp {
                    db: db.clone(),
                    table: Arc::from(child.as_str()),
                };
                push_task(conn, conn_id, seq, worker_id, op, shard_inboxes, num_shards);
                return true;
            }
        }
    }
    start_probes(
        conn,
        conn_id,
        seq,
        worker_id,
        db,
        shard_inboxes,
        num_shards,
        refs,
        pks,
        resume,
    )
}

mod probe;
mod reply;

use probe::start_probes;
pub(crate) use reply::fk_restr_on_reply;
