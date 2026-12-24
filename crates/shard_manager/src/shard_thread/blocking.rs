// inline 阻塞请求处理（从 shard_thread.rs 拆出）。
use super::*;
use crate::reply::ReplySender;

pub(crate) struct DeferredWalReply {
    reply: ReplySender,
    req_id: u64,
    result: ShardResponse,
}

/// **inline 处理请求**: 同步阻塞当前 shard 线程, 跑 engine async API.
/// Strict 写请求的成功回复延迟到批末统一 WAL barrier (组提交), 与
/// ShardTask/Batch 路径保持同一持久化语义.
pub(crate) fn handle_request_blocking(
    engine: &std::rc::Rc<std::cell::RefCell<Option<StorageEngine>>>,
    req: ShardRequest,
    shard_id: usize,
    reply_sink: &StdMutex<Option<Arc<dyn ReplySink>>>,
    deferred_wal: &mut Vec<DeferredWalReply>,
) {
    // ⭐ 顺序修复 (F1): 先 flush 已 defer 的 strict 写回复, 再处理当前请求,
    // 避免当前请求的回复越过更早的 deferred 回复 (legacy reply channel 错位).
    if !deferred_wal.is_empty() {
        flush_deferred_wal_replies(engine, deferred_wal, shard_id, reply_sink);
    }

    // 从 req 中取出 reply 句柄
    let reply = match &req {
        ShardRequest::Put { reply, .. }
        | ShardRequest::Get { reply, .. }
        | ShardRequest::Delete { reply, .. }
        | ShardRequest::CreateTable { reply, .. }
        | ShardRequest::CreateDb { reply, .. }
        | ShardRequest::ListDbsWithIds { reply }
        | ShardRequest::ListDbsWithPageSize { reply }
        | ShardRequest::SetSchema { reply, .. }
        | ShardRequest::PrepareCreateDb { reply, .. }
        | ShardRequest::CommitCreateDb { reply, .. }
        | ShardRequest::AbortCreateDb { reply, .. }
        | ShardRequest::PrepareCreateTable { reply, .. }
        | ShardRequest::CommitCreateTable { reply, .. }
        | ShardRequest::AbortCreateTable { reply, .. }
        | ShardRequest::Shutdown { reply }
        | ShardRequest::Flush { reply }
        | ShardRequest::Batch { reply, .. } => reply.clone(),
    };

    // 辅助: 同时写 reply 和 (如启用) reply_bus
    //
    // ⭐ 顺序修复 (2026-07-26): 先推 sink 再 reply.send —— reply.send 会唤醒
    // client 线程, 若 sink 后推, client 醒来立即读 sink 可能读到缺条目
    // (全量并行测试下 integration_reply_bus 偶发 1/2 失败).
    let send_reply = |resp: ShardResponse, req_id: u64| {
        // 1. 网络 reply bus (req_id > 0 时) — 先于唤醒
        if req_id > 0 {
            let sink_opt = reply_sink.lock().expect("reply_sink lock").clone();
            if let Some(sink) = sink_opt {
                sink.push_reply(req_id, shard_id as u32, resp.clone());
            }
        }
        // 2. 旧 channel reply (兼容) — reply.send 消耗 self, 所以 clone
        let _ = reply.clone().send(resp);
    };

    let mut e_borrow = engine.borrow_mut();
    let e = match e_borrow.as_mut() {
        Some(e) => e,
        None => {
            send_reply(
                Err(ShardErrorKind::StorageError("engine not init".into())),
                0,
            );
            return;
        }
    };
    match req {
        ShardRequest::Put {
            db,
            table,
            key,
            val,
            req_id,
            ..
        } => {
            let r = block_on_io(e.table_put(&db, &table, &key, &val));
            match r {
                Ok(_) if e.wal_mode() == storage::wal::WalMode::Strict && e.wal_needs_sync() => {
                    deferred_wal.push(DeferredWalReply {
                        reply: reply.clone(),
                        req_id,
                        result: Ok(ShardReply::PutOk),
                    });
                }
                Ok(_) => send_reply(Ok(ShardReply::PutOk), req_id),
                Err(err) => send_reply(Err(ShardErrorKind::from_storage_display(&err)), req_id),
            }
        }
        ShardRequest::Get {
            db,
            table,
            key,
            req_id,
            ..
        } => {
            let r = block_on_io(e.table_get(&db, &table, &key));
            send_reply(
                match r {
                    Ok(v) => Ok(ShardReply::GetValue(v)),
                    Err(err) => Err(ShardErrorKind::from_storage_display(&err)),
                },
                req_id,
            );
        }
        ShardRequest::Delete {
            db,
            table,
            key,
            req_id,
            ..
        } => {
            let r = block_on_io(e.table_delete(&db, &table, &key));
            match r {
                Ok(b) if e.wal_mode() == storage::wal::WalMode::Strict && e.wal_needs_sync() => {
                    deferred_wal.push(DeferredWalReply {
                        reply: reply.clone(),
                        req_id,
                        result: Ok(ShardReply::DeleteExisted(b)),
                    });
                }
                Ok(b) => send_reply(Ok(ShardReply::DeleteExisted(b)), req_id),
                Err(err) => send_reply(Err(ShardErrorKind::from_storage_display(&err)), req_id),
            }
        }
        ShardRequest::CreateTable { db, table, .. } => {
            let r = block_on_io(e.create_table(&db, &table));
            // ⭐ WAL (F60): DDL 不进 WAL (catalog 页写), 立即全量落盘保持久
            // (低频; 重放时表必存在)
            if r.is_ok() && e.wal_mode() != storage::wal::WalMode::Off {
                let _ = block_on_io(e.flush());
            }
            let _ = reply.send(match r {
                Ok(vpid) => Ok(ShardReply::CreateTableOk(vpid)),
                Err(err) => Err(ShardErrorKind::from_storage_display(&err)),
            });
        }
        ShardRequest::CreateDb { db, page_size, .. } => {
            let r = block_on_io(e.create_db_with_page_size(&db, page_size));
            if r.is_ok() && e.wal_mode() != storage::wal::WalMode::Off {
                let _ = block_on_io(e.flush());
            }
            let _ = reply.send(match r {
                Ok(_) => Ok(ShardReply::CreateDbOk),
                Err(err) => Err(ShardErrorKind::from_storage_display(&err)),
            });
        }
        ShardRequest::ListDbsWithIds { .. } => {
            // ⭐ D2 (分库): resolver (id, name) 全表 — 兼容旧调用方
            let _ = reply.send(Ok(ShardReply::DbList(e.list_dbs_with_ids())));
        }
        ShardRequest::ListDbsWithPageSize { .. } => {
            // ⭐ D2 (分库): resolver (id, name) + registry 页大小.
            // 旧 8B DB 的 MetaPage 未记录页大小时, registry 已回退 16 KiB;
            // 这里再兜底一次, 避免元数据暴露出现缺失值.
            let list = e
                .list_dbs_with_ids()
                .into_iter()
                .map(|(id, name)| {
                    let page_size = e
                        .db_page_size(&name)
                        .unwrap_or(storage::TABLE_DEFAULT_PAGE_SIZE);
                    (id, name, page_size)
                })
                .collect();
            let _ = reply.send(Ok(ShardReply::DbListWithPageSize(list)));
        }
        ShardRequest::SetSchema {
            db, table, bytes, ..
        } => {
            // ⭐ Q5: 反序列化校验后落 [$] 行 + 常驻镜像 (幂等)
            let r = storage::schema::TableSchema::decode(&bytes)
                .map_err(|err| ShardErrorKind::StorageError(err.to_string()))
                .and_then(|schema| {
                    block_on_io(e.set_schema(&db, &table, &schema))
                        .map_err(|err| ShardErrorKind::from_storage_display(&err))
                });
            let _ = reply.send(match r {
                Ok(()) => Ok(ShardReply::PutOk),
                Err(kind) => Err(kind),
            });
        }
        ShardRequest::PrepareCreateDb { db, page_size, .. } => {
            let r = block_on_io(e.create_db_with_page_size(&db, page_size));
            // ⭐ WAL (F60): DDL 不进 WAL → 立即落盘 (2PC 生产建库路径)
            if r.is_ok() && e.wal_mode() != storage::wal::WalMode::Off {
                let _ = block_on_io(e.flush());
            }
            let _ = reply.send(match r {
                Ok(_) => Ok(ShardReply::PrepareOk),
                Err(err) => Err(ShardErrorKind::from_storage_display(&err)),
            });
        }
        ShardRequest::CommitCreateDb { .. } => {
            let _ = reply.send(Ok(ShardReply::CommitOk));
        }
        ShardRequest::AbortCreateDb { db, .. } => {
            let _ = block_on_io(e.drop_db(&db));
            let _ = reply.send(Ok(ShardReply::AbortOk));
        }
        ShardRequest::PrepareCreateTable {
            db,
            table,
            page_size,
            vector_index_type,
            ..
        } => {
            let default_ps = e.default_page_size();
            let ps = match page_size {
                Some(ps) => ps,
                None => e.db_page_size(&db).unwrap_or(default_ps),
            };
            let r = match vector_index_type {
                Some(code) => match storage::vector_table::VectorIndexType::from_code(code) {
                    Some(index_type) => block_on_io(e.create_vector_table(&db, &table, index_type)),
                    None => Err(storage::registry::RegistryError::TableOp(format!(
                        "unknown vector index type code {code}"
                    ))),
                },
                None => block_on_io(e.create_table_with_options(&db, &table, ps)),
            };
            // ⭐ WAL (F60): DDL 不进 WAL → 立即落盘 (2PC 生产建表路径)
            if r.is_ok() && e.wal_mode() != storage::wal::WalMode::Off {
                let _ = block_on_io(e.flush());
            }
            let _ = reply.send(match r {
                Ok(_) => Ok(ShardReply::PrepareOk),
                Err(err) => Err(ShardErrorKind::from_storage_display(&err)),
            });
        }
        ShardRequest::CommitCreateTable { .. } => {
            let _ = reply.send(Ok(ShardReply::CommitOk));
        }
        ShardRequest::AbortCreateTable { db, table, .. } => {
            let _ = block_on_io(e.drop_table(&db, &table));
            let _ = reply.send(Ok(ShardReply::AbortOk));
        }
        ShardRequest::Shutdown { .. } => {
            let _ = reply.send(Ok(ShardReply::ShutdownOk));
        }
        ShardRequest::Flush { .. } => {
            let _ = reply.send(Err(ShardErrorKind::StorageError(
                "flush should be handled in main loop".into(),
            )));
        }
        ShardRequest::Batch { .. } => {
            let _ = reply.send(Err(ShardErrorKind::StorageError(
                "batch should be handled in main loop".into(),
            )));
        }
    }
}

/// Flush replies deferred by strict blocking writes after one shared WAL
/// barrier for the whole shard request batch.
pub(crate) fn flush_deferred_wal_replies(
    engine: &std::rc::Rc<std::cell::RefCell<Option<StorageEngine>>>,
    deferred: &mut Vec<DeferredWalReply>,
    shard_id: usize,
    reply_sink: &StdMutex<Option<Arc<dyn ReplySink>>>,
) {
    if deferred.is_empty() {
        return;
    }
    let mut wal_err: Option<String> = None;
    {
        let mut e_borrow = engine.borrow_mut();
        match e_borrow.as_mut() {
            Some(e) => {
                if e.wal_mode() == storage::wal::WalMode::Strict && e.wal_needs_sync() {
                    // ⭐ 爆炸半径收敛 (F2): barrier 失败立即重试一次, 两次都失败
                    // 才把整批回复标记为错误, 并记录两次失败原因.
                    match block_on_io(e.wal_barrier()) {
                        Ok(()) => {}
                        Err(first_err) => {
                            nlog::error!(
                                "shard",
                                "WAL blocking-batch barrier failed (attempt 1), retrying: {first_err}"
                            );
                            match block_on_io(e.wal_barrier()) {
                                Ok(()) => {}
                                Err(second_err) => {
                                    nlog::error!(
                                        "shard",
                                        "WAL blocking-batch barrier failed (attempt 2): {second_err} (first: {first_err})"
                                    );
                                    wal_err = Some(format!(
                                        "WAL persist failed (after retry): {second_err} (first: {first_err})"
                                    ));
                                }
                            }
                        }
                    }
                }
            }
            // ⭐ F3: engine 已被 take 时不能把延迟写当成功回复.
            None => {
                wal_err = Some("engine not init".into());
            }
        }
    }
    for item in deferred.drain(..) {
        let resp = match &wal_err {
            Some(msg) => Err(ShardErrorKind::StorageError(msg.clone())),
            None => item.result,
        };
        if item.req_id > 0 {
            let sink_opt = reply_sink.lock().expect("reply_sink lock").clone();
            if let Some(sink) = sink_opt {
                sink.push_reply(item.req_id, shard_id as u32, resp.clone());
            }
        }
        let _ = item.reply.send(resp);
    }
}
