// ShardRequest::Batch 批量请求处理（从 shard_thread_main 拆出）。
use super::batch_exec::exec_batch_op;
use super::*;
use crate::reply::ReplySender;

pub(crate) fn handle_batch_request(
    engine: &std::rc::Rc<std::cell::RefCell<Option<StorageEngine>>>,
    vector_indices: &mut VectorIndexManager,
    reply_sink: &Arc<StdMutex<Option<Arc<dyn ReplySink>>>>,
    shard_id: usize,
    ops: Vec<BatchOp>,
    req_id: u64,
    reply: ReplySender,
) {
    let mut e_borrow = engine.borrow_mut();
    if let Some(e) = e_borrow.as_mut() {
        let mut results = Vec::with_capacity(ops.len());
        for op in ops {
            // ⭐ T1: 惰性建表 (已存在 = registry 纯内存查表);
            // SetSchemaOp 显式携带页大小时按该值建表.
            {
                let ensure = match &op {
                    crate::request::BatchOp::SetSchemaOp {
                        db,
                        table,
                        page_size,
                        ..
                    } => match page_size {
                        None => block_on_io(e.ensure_table(db, table)),
                        Some(ps) => block_on_io(e.ensure_table_with_options(db, table, *ps)),
                    },
                    crate::request::BatchOp::SegmentStats { .. }
                    | crate::request::BatchOp::CatalogDump { .. } => Ok(()),
                    // ⭐ 推理地基 P1: 代际查询不涉及表, 跳过惰性建表
                    // (它的 locator 是空 db/table, ensure_table 必失败)
                    crate::request::BatchOp::CommitEpoch => Ok(()),
                    crate::request::BatchOp::PutVec { db, table, .. } => {
                        block_on_io(e.ensure_vector_table_loaded(
                            db,
                            table,
                            storage::vector_table::VectorIndexType::Flat,
                        ))
                    }
                    crate::request::BatchOp::GetVec { db, table, .. }
                    | crate::request::BatchOp::VecSearch { db, table, .. }
                    | crate::request::BatchOp::DeleteVec { db, table, .. } => {
                        block_on_io(e.ensure_vector_table_loaded_read_only(
                            db,
                            table,
                            storage::vector_table::VectorIndexType::Flat,
                        ))
                    }
                    _ => {
                        let (db, table, _) = op.locator();
                        block_on_io(e.ensure_table(db, table))
                    }
                };
                if let Err(err) = ensure {
                    results.push(BatchResult::Error(err.to_string()));
                    continue;
                }
            }
            let r = exec_batch_op(e, &mut *vector_indices, op);
            results.push(r);
        }
        // ⭐ WAL (F60) strict: 回复前持久化屏障 (一个 Batch 多 op
        // 天然共享一次 fsync); reply 到达 ⇒ 已落盘.
        // ⭐ 2026-10-17 (审计 P2): barrier 失败必须让客户端看到
        // 错误 — 旧实现只记日志后仍发成功回复, 客户端以为写已
        // 持久化, 违背 strict (crash 零丢失) 语义.
        let mut wal_err: Option<String> = None;
        if e.wal_mode() == storage::wal::WalMode::Strict
            && e.wal_needs_sync()
            && let Err(err) = block_on_io(e.wal_barrier())
        {
            nlog::error!("shard", "WAL barrier failed: {err}");
            wal_err = Some(format!("WAL persist failed: {err}"));
        }
        let reply_msg = match wal_err {
            Some(msg) => Err(crate::request::ShardErrorKind::StorageError(msg)),
            None => Ok(ShardReply::BatchResults(results)),
        };
        let _ = reply.send(reply_msg.clone());
        // reply_bus 支持
        if req_id > 0 {
            let sink_opt = reply_sink.lock().expect("reply_sink lock").clone();
            if let Some(sink) = sink_opt {
                sink.push_reply(req_id, shard_id as u32, reply_msg);
            }
        }
    } else {
        let _ = reply.send(Err(ShardErrorKind::StorageError("engine not init".into())));
    }
}
