// ShardTask 批处理（从 shard_thread_main 拆出）。
use super::*;

#[allow(clippy::too_many_arguments)]
pub(super) fn process_task_batch(
    engine: &std::rc::Rc<std::cell::RefCell<Option<StorageEngine>>>,
    task_inbox: crate::task_inbox::SharedTaskInbox,
    vector_indices: &mut VectorIndexManager,
    rt: &scheduler::SchedHandle,
    pending_vector_searches: &mut Vec<PendingVectorSearch>,
    blocked_vector_tasks: &mut HashMap<u64, VecDeque<(u64, ShardTask)>>,
    reply_bus_set: &Arc<crate::task_reply_bus::ReplyBusSet>,
    deferred_tasks: &mut VecDeque<(u64, ShardTask)>,
    tasks: Vec<(u64, ShardTask)>,
    put_batching: bool,
    turn_budget: &ForegroundTurnBudget,
    should_shutdown: bool,
) -> usize {
    let mut served_task_count = 0usize;
    let mut e_borrow = engine.borrow_mut();
    if let Some(e) = e_borrow.as_mut() {
        // ⭐ WAL (F60) strict 组提交: 本轮有未 sync 写时回复押后,
        // 轮末一次 fsync 后统一 push (N 个写共享一次 fsync)
        let strict = e.wal_mode() == storage::wal::WalMode::Strict;
        let mut held: Vec<(u32, crate::request::TaskResult)> = Vec::new();
        // A network pipeline reaches a shard as many independent
        // `BatchOp::Put`s.  Execute adjacent writes for one table via
        // the existing storage batch path: it sorts keys and reuses a
        // LeafGuide/page write batch.  Non-Put commands are strict
        // barriers, preserving the observable order of SET/GET/DEL.
        let mut pending_tasks: VecDeque<_> = tasks.into();
        let mut previous_task_was_long = false;
        while !pending_tasks.is_empty() {
            if previous_task_was_long && !should_shutdown {
                crate::PROBE
                    .task_turn_budget_cuts
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                deferred_tasks.append(&mut pending_tasks);
                break;
            }
            let (task_seq, task) = pending_tasks.pop_front().expect("checked non-empty");
            served_task_count += 1;
            let task_start =
                (crate::PROBE.is_enabled() || turn_budget.enabled()).then(std::time::Instant::now);
            let crate::request::ShardTask {
                conn_id,
                req_id,
                worker_id,
                group,
                op,
            } = task;

            if blocked_vector_tasks.contains_key(&conn_id) {
                blocked_vector_tasks
                    .get_mut(&conn_id)
                    .expect("blocked connection exists")
                    .push_back((
                        task_seq,
                        ShardTask {
                            conn_id,
                            req_id,
                            worker_id,
                            group,
                            op,
                        },
                    ));
                continue;
            }

            if put_batching
                && let crate::request::BatchOp::Put {
                    db,
                    table,
                    key,
                    val,
                } = op
            {
                let mut replies = vec![PutReply {
                    conn_id,
                    req_id,
                    worker_id,
                    group,
                }];
                let mut pairs = vec![(key, val)];

                // Keep the run contiguous: an intervening operation
                // may observe or modify one of these keys.
                while pairs.len() < PUT_RUN_MAX {
                    let same_table = matches!(
                        pending_tasks.front(),
                        Some((
                            _,
                            crate::request::ShardTask {
                                conn_id: next_conn_id,
                                op: crate::request::BatchOp::Put { db: next_db, table: next_table, .. },
                                ..
                            }
                        )) if next_conn_id == &conn_id
                            && next_db == &db
                            && next_table == &table
                            && !blocked_vector_tasks.contains_key(next_conn_id)
                    );
                    if !same_table {
                        break;
                    }
                    let (_, next) = pending_tasks.pop_front().expect("front checked above");
                    let crate::request::ShardTask {
                        conn_id,
                        req_id,
                        worker_id,
                        group,
                        op: crate::request::BatchOp::Put { key, val, .. },
                    } = next
                    else {
                        unreachable!("front checked as Put")
                    };
                    replies.push(PutReply {
                        conn_id,
                        req_id,
                        worker_id,
                        group,
                    });
                    pairs.push((key, val));
                    served_task_count += 1;
                }

                // A one-item run keeps the old single-Put path.  This
                // avoids adding batch-vector/sort overhead for normal
                // unpipelined clients and keeps its exact row-count
                // accounting behaviour.
                if pairs.len() == 1 {
                    let (key, val) = pairs.pop().expect("one pair");
                    let reply = replies.pop().expect("one reply");
                    let result = if let Err(err) = block_on_io(e.ensure_table(&db, &table)) {
                        crate::request::BatchResult::Error(err.to_string())
                    } else {
                        exec_task_op(
                            e,
                            &mut *vector_indices,
                            crate::request::BatchOp::Put {
                                db,
                                table,
                                key,
                                val,
                            },
                        )
                    };
                    let tr = crate::request::TaskResult {
                        conn_id: reply.conn_id,
                        req_id: reply.req_id,
                        group: reply.group,
                        result,
                    };
                    if strict && e.wal_needs_sync() {
                        held.push((reply.worker_id, tr));
                    } else {
                        reply_bus_set.get(reply.worker_id).push(tr);
                    }
                    if let Some(start) = task_start {
                        let elapsed_ns = start.elapsed().as_nanos() as u64;
                        if crate::PROBE.is_enabled() {
                            crate::PROBE.task_exec_ns.record(elapsed_ns);
                        }
                        previous_task_was_long = turn_budget.task_is_long(elapsed_ns);
                    }
                    continue;
                }

                let batch_result = match block_on_io(e.ensure_table(&db, &table)) {
                    Err(err) => crate::request::BatchResult::Error(err.to_string()),
                    Ok(()) => match block_on_io(e.table_put_many(&db, &table, &pairs)) {
                        Ok(()) => crate::request::BatchResult::PutOk,
                        // A batch storage failure has no per-key
                        // attribution.  Report the same error to every
                        // original request rather than retrying a
                        // partially-applied batch.
                        Err(err) => crate::request::BatchResult::Error(err.to_string()),
                    },
                };
                for reply in replies {
                    let tr = crate::request::TaskResult {
                        conn_id: reply.conn_id,
                        req_id: reply.req_id,
                        group: reply.group,
                        result: batch_result.clone(),
                    };
                    if strict && e.wal_needs_sync() {
                        held.push((reply.worker_id, tr));
                    } else {
                        reply_bus_set.get(reply.worker_id).push(tr);
                    }
                }
                if let Some(start) = task_start {
                    let elapsed_ns = start.elapsed().as_nanos() as u64;
                    if crate::PROBE.is_enabled() {
                        crate::PROBE.put_run_exec_ns.record(elapsed_ns);
                    }
                    previous_task_was_long = turn_budget.task_is_long(elapsed_ns);
                }
                continue;
            }

            // ⭐ T1: 惰性建表 (已存在 = registry 纯内存查表);
            // ⭐ F66: CatalogDump 等无表名的元 op 跳过 (table 空)
            {
                let (db, table, _) = op.locator();
                if !table.is_empty() {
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
                        _ => block_on_io(e.ensure_table(db, table)),
                    };
                    if let Err(err) = ensure {
                        reply_bus_set
                            .get(worker_id)
                            .push(crate::request::TaskResult {
                                conn_id,
                                req_id,
                                group,
                                result: crate::request::BatchResult::Error(err.to_string()),
                            });
                        if let Some(start) = task_start {
                            let elapsed_ns = start.elapsed().as_nanos() as u64;
                            if crate::PROBE.is_enabled() {
                                crate::PROBE.task_exec_ns.record(elapsed_ns);
                            }
                            previous_task_was_long = turn_budget.task_is_long(elapsed_ns);
                        }
                        continue;
                    }
                }
            }
            if let crate::request::BatchOp::VecSearch {
                db,
                table,
                scope,
                query,
                metric,
                k,
                ..
            } = &op
            {
                let request = crate::vector_index::IndexSearchRequest::new(
                    scope.clone(),
                    query.clone(),
                    *metric,
                    *k,
                );
                let future = vector_indices.search_future(e, db.as_ref(), table.as_ref(), &request);
                let (sender, receiver) = mpsc::channel();
                blocked_vector_tasks.entry(conn_id).or_default();
                let wake_inbox = task_inbox.clone();
                scheduler::spawn_on(rt, async move {
                    let result = match future.await {
                        Ok(candidates) => crate::request::BatchResult::VecSearchResults(candidates),
                        Err(error) => vector_error(error),
                    };
                    let _ = sender.send(crate::request::TaskResult {
                        conn_id,
                        req_id,
                        group,
                        result,
                    });
                    wake_inbox.notify();
                });
                pending_vector_searches.push(PendingVectorSearch {
                    worker_id,
                    conn_id,
                    receiver,
                });
                continue;
            }
            let is_put = matches!(&op, crate::request::BatchOp::Put { .. });
            let result = exec_task_op(e, &mut *vector_indices, op);
            if is_put
                && crate::PROBE.is_enabled()
                && let Some(trace) = e.take_last_put_trace()
            {
                crate::PROBE.put_open_table_ns.record(trace.open_table_ns);
                crate::PROBE.put_btree_ns.record(trace.btree_ns);
                crate::PROBE.put_wal_ns.record(trace.wal_ns);
                crate::PROBE.put_root_update_ns.record(trace.root_update_ns);
                if trace.root_split {
                    crate::PROBE
                        .put_root_splits
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                }
                crate::PROBE.put_pager_nowchunk_hits.fetch_add(
                    trace.pager.nowchunk_hits,
                    std::sync::atomic::Ordering::Relaxed,
                );
                crate::PROBE.put_pager_write_queue_hits.fetch_add(
                    trace.pager.write_queue_hits,
                    std::sync::atomic::Ordering::Relaxed,
                );
                crate::PROBE
                    .put_pager_lru_hits
                    .fetch_add(trace.pager.lru_hits, std::sync::atomic::Ordering::Relaxed);
                crate::PROBE.put_pager_disk_misses.fetch_add(
                    trace.pager.disk_misses,
                    std::sync::atomic::Ordering::Relaxed,
                );
                crate::PROBE.put_pager_write_residency_loads.fetch_add(
                    trace.pager.write_residency_disk_loads,
                    std::sync::atomic::Ordering::Relaxed,
                );
                crate::PROBE.put_pager_disk_read_ns.fetch_add(
                    trace.pager.disk_read_ns,
                    std::sync::atomic::Ordering::Relaxed,
                );
            }
            if let Some(start) = task_start {
                let elapsed_ns = start.elapsed().as_nanos() as u64;
                if crate::PROBE.is_enabled() {
                    crate::PROBE.task_exec_ns.record(elapsed_ns);
                }
                previous_task_was_long = turn_budget.task_is_long(elapsed_ns);
            }
            // ⭐ WAL (F60) strict: 本轮已有未持久化写 → 回复押到轮末
            // barrier 后 (读 op 在无待 sync 内容时仍直发)
            let tr = crate::request::TaskResult {
                conn_id,
                req_id,
                group,
                result,
            };
            if strict && e.wal_needs_sync() {
                held.push((worker_id, tr));
            } else {
                reply_bus_set.get(worker_id).push(tr);
            }
        }
        if !held.is_empty() {
            // ⭐ 2026-10-17 (审计 P2): barrier 失败 → held 回复改发错误,
            // 不得把未持久化的写当成功回复 (strict 语义).
            let wal_err = match block_on_io(e.wal_barrier()) {
                Ok(()) => None,
                Err(err) => {
                    nlog::error!("shard", "WAL group-commit barrier failed: {err}");
                    Some(format!("WAL persist failed: {err}"))
                }
            };
            for (wid, mut tr) in held {
                if let Some(msg) = &wal_err {
                    tr.result = crate::request::BatchResult::Error(msg.clone());
                }
                reply_bus_set.get(wid).push(tr);
            }
        }
    }
    served_task_count
}
