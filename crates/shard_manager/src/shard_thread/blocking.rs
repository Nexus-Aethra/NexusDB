// inline 阻塞请求处理（从 shard_thread.rs 拆出）。
use super::*;

/// **inline 处理请求**: 同步阻塞当前 shard 线程, 跑 engine async API.
pub(crate) fn handle_request_blocking(
    engine: &std::rc::Rc<std::cell::RefCell<Option<StorageEngine>>>,
    req: ShardRequest,
    shard_id: usize,
    reply_sink: &StdMutex<Option<Arc<dyn ReplySink>>>,
) {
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
            // ⭐ WAL (F60) strict: 同步慢路径也保证回复前持久化;
            // ⭐ 2026-10-17 (审计 P2): barrier 失败同样要回错误 (旧实现 `let _ =` 吞掉).
            let mut wal_err: Option<String> = None;
            if e.wal_mode() == storage::wal::WalMode::Strict
                && e.wal_needs_sync()
                && let Err(err) = block_on_io(e.wal_barrier())
            {
                nlog::error!("shard", "WAL barrier failed: {err}");
                wal_err = Some(format!("WAL persist failed: {err}"));
            }
            send_reply(
                match (r, wal_err) {
                    (_, Some(msg)) => Err(ShardErrorKind::StorageError(msg)),
                    (Ok(_), None) => Ok(ShardReply::PutOk),
                    (Err(err), None) => Err(ShardErrorKind::from_storage_display(&err)),
                },
                req_id,
            );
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
            // ⭐ 2026-10-17 (审计 P2): barrier 失败回错误 (同 Put 路径).
            let mut wal_err: Option<String> = None;
            if e.wal_mode() == storage::wal::WalMode::Strict
                && e.wal_needs_sync()
                && let Err(err) = block_on_io(e.wal_barrier())
            {
                nlog::error!("shard", "WAL barrier failed: {err}");
                wal_err = Some(format!("WAL persist failed: {err}"));
            }
            send_reply(
                match (r, wal_err) {
                    (_, Some(msg)) => Err(ShardErrorKind::StorageError(msg)),
                    (Ok(b), None) => Ok(ShardReply::DeleteExisted(b)),
                    (Err(err), None) => Err(ShardErrorKind::from_storage_display(&err)),
                },
                req_id,
            );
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
