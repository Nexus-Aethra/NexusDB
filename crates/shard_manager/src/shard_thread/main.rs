// shard 线程主循环（从 shard_thread.rs 拆出）。
use super::task_body::process_task_batch;
use super::*;

/// shard 线程主函数. ⭐ 同时处理 ShardRequest (admin) 和 ShardTask (KV ops).
#[allow(clippy::too_many_arguments)]
pub(crate) fn shard_thread_main(
    shard_id: usize,
    storage_opts: OpenOptions,
    page_size: u16,
    _router: Arc<dyn Router>,
    inbox: crate::inbox::SharedInbox,
    task_inbox: crate::task_inbox::SharedTaskInbox,
    reply_sink: Arc<StdMutex<Option<Arc<dyn ReplySink>>>>,
    reply_bus_set: Arc<crate::task_reply_bus::ReplyBusSet>,
) {
    use std::cell::RefCell;
    use std::rc::Rc;

    // VectorArena files live beside this shard's .block files.
    let vector_wal_mode = storage_opts.wal_mode;
    let vector_root = storage_opts.block_dir.clone().unwrap_or_else(|| {
        let db_name = storage_opts
            .db_name
            .clone()
            .unwrap_or_else(|| storage::types::DEFAULT_DB_NAME.to_string());
        storage_opts
            .block_root
            .join(db_name)
            .join(format!("shard_{}", storage_opts.shard_id))
    });

    // T18c: 支持 SQPOLL (sqpoll_ms > 0 时启用内核线程轮询)
    let sqpoll_ms = storage_opts.io_config.sqpoll_ms;
    let scheduler = if sqpoll_ms > 0 {
        scheduler::Scheduler::new_with_sqpoll(sqpoll_ms)
    } else {
        scheduler::Scheduler::new()
    };
    let rt = scheduler::SchedHandle::new(scheduler);
    rt.set_current();

    let engine: Rc<RefCell<Option<StorageEngine>>> = Rc::new(RefCell::new(None));

    let engine_init = engine.clone();
    let init_result: Rc<RefCell<Option<Result<(), storage::StorageError>>>> =
        Rc::new(RefCell::new(None));
    let init_result_clone = init_result.clone();

    let init_fut = Box::pin(async move {
        let result = StorageEngine::open(storage_opts).await;
        match result {
            Ok(mut e) => {
                e.set_default_page_size(page_size);
                *engine_init.borrow_mut() = Some(e);
                *init_result_clone.borrow_mut() = Some(Ok(()));
            }
            Err(e) => {
                *init_result_clone.borrow_mut() = Some(Err(e));
            }
        }
    });
    scheduler::spawn_on(&rt, init_fut);

    while init_result.borrow().is_none() {
        rt.clone().drive_until_idle(1000);
    }
    if init_result.borrow().as_ref().unwrap().is_err() {
        let err = init_result
            .borrow()
            .as_ref()
            .unwrap()
            .as_ref()
            .err()
            .map(|e| format!("{e:?}"));
        nlog::error!(
            "shard",
            "shard-{shard_id} engine init failed: {err:?}, exiting"
        );
        return;
    }
    drop(init_result);
    nlog::info!("shard", "shard-{shard_id} engine ready");

    // ⭐ 探针启用: NLOG_PROBE=1 时 dump_all() 可输出各阶段 histogram.
    if std::env::var("NLOG_PROBE").ok().as_deref() == Some("1") {
        crate::PROBE.enable();
        nlog::info!("shard", "probes enabled (NLOG_PROBE=1)");
    }

    // Per-shard canonical vector scopes.  The shard loop is single-threaded,
    // so arena mutation and epoch publication need no additional locking.
    let mut vector_indices = VectorIndexManager::new(vector_root, vector_wal_mode);
    if let Some(engine) = engine.borrow_mut().as_mut()
        && let Err(error) = vector_indices.rebuild(engine)
    {
        nlog::error!(
            "shard",
            "shard-{shard_id} vector index rebuild failed: {error}"
        );
        return;
    }
    let mut pending_vector_searches: Vec<PendingVectorSearch> = Vec::new();
    let mut blocked_vector_tasks: HashMap<u64, VecDeque<(u64, ShardTask)>> = HashMap::new();
    let mut last_vector_checkpoint = std::time::Instant::now();
    let mut last_vector_compact = std::time::Instant::now();

    // ⭐ 异步落盘完成槽
    let flush_done: FlushDoneSlot = Rc::new(RefCell::new(Vec::new()));

    // ⭐ 主循环: 同时 poll 两个 inbox (ShardRequest + ShardTask)
    //
    // ⭐ 方向 1 优化 (2026-07-24): 慢路径从 yield 自旋改为 poll() 真阻塞双 eventfd.
    // 前提是 drain() 已修复丢唤醒竞态 (先重置 pending 再 pop),
    // 否则睡眠后可能永久错过通知. 10ms timeout 兑底驱动周期刷盘.
    const SPIN_ROUNDS_BEFORE_PARK: u32 = 1024;
    // Limit a foreground service turn so a large TaskInbox burst cannot make
    // later requests wait behind an unbounded drain.
    let mut task_window = AdaptiveTaskWindow::from_env();
    let turn_budget = ForegroundTurnBudget::from_env();
    // ⭐ 审计 P2 (2026-10-17): 跨 inbox 定序 — deferred 容器也带入队序号.
    let mut deferred_tasks: VecDeque<(u64, crate::request::ShardTask)> = VecDeque::new();
    // 本轮先处理 tasks 时被延后的 requests (序号保证它们仍是全局最老的一批).
    let mut deferred_requests: VecDeque<(u64, crate::request::ShardRequest)> = VecDeque::new();
    const FOREGROUND_DATA_ADMISSION: usize = 2;
    nlog::info!(
        "shard",
        "shard-{shard_id} adaptive task window: {} (enabled={}, target_us={}, fair_turn_budget_us={})",
        task_window.limit(),
        task_window.enabled,
        task_window.target_round_ns / 1_000,
        turn_budget.budget_ns.unwrap_or(0) / 1_000,
    );

    loop {
        // spin poll 两个 inbox, 任一有数据就退出 spin
        let mut spins = 0u32;
        let (batch, mut tasks) = loop {
            let mut b = inbox.drain();
            let t = if deferred_tasks.is_empty() {
                task_inbox.drain_up_to(task_window.limit())
            } else {
                deferred_tasks
                    .drain(..deferred_tasks.len().min(task_window.limit()))
                    .collect()
            };
            // ⭐ 审计 P2 (2026-10-17): 跨 inbox 全序 — 两个 inbox 各是一个独立
            // ring, 单看各自都是 FIFO, 但跨 ring 无顺序保证. 入队时打了全局单调
            // 序号 (ENQ_SEQ), 这里按序号决定本轮处理顺序: 最老的 task 早于最老的
            // request 时, requests 延到下一轮 (它们仍是全局最老, 下轮必先处理),
            // 从而保证"同一来源跨 inbox 的消息按发送顺序执行".
            let tasks_first =
                crate::inbox::tasks_first(t.first().map(|(s, _)| *s), b.first().map(|(s, _)| *s));
            if tasks_first {
                deferred_requests.extend(b.drain(..));
                b.clear();
            }
            if !b.is_empty() || !t.is_empty() || !deferred_requests.is_empty() {
                break (b, t);
            }
            spins += 1;
            if spins >= SPIN_ROUNDS_BEFORE_PARK {
                // 慢速路径: poll() 阻塞等两个 eventfd (零 CPU, 精确唤醒).
                // timeout 10ms: 周期性醒来驱动自动持久化检查.
                #[cfg(target_os = "linux")]
                let mut fds = [
                    libc::pollfd {
                        fd: inbox.eventfd(),
                        events: libc::POLLIN,
                        revents: 0,
                    },
                    libc::pollfd {
                        fd: task_inbox.eventfd(),
                        events: libc::POLLIN,
                        revents: 0,
                    },
                ];
                #[cfg(target_os = "linux")]
                unsafe {
                    libc::poll(fds.as_mut_ptr(), 2, 10);
                }
                // 消耗 eventfd 计数 (仅在 POLLIN 时读; eventfd 是 blocking 模式,
                // 计数为 0 时读会阻塞)
                #[cfg(target_os = "linux")]
                if fds[0].revents & libc::POLLIN != 0 {
                    let mut v: u64 = 0;
                    unsafe {
                        libc::read(inbox.eventfd(), &mut v as *mut u64 as *mut libc::c_void, 8);
                    }
                }
                #[cfg(target_os = "linux")]
                if fds[1].revents & libc::POLLIN != 0 {
                    let mut v: u64 = 0;
                    unsafe {
                        libc::read(
                            task_inbox.eventfd(),
                            &mut v as *mut u64 as *mut libc::c_void,
                            8,
                        );
                    }
                }
                #[cfg(not(target_os = "linux"))]
                std::thread::sleep(std::time::Duration::from_millis(1));
                let mut b = inbox.drain();
                let t = if deferred_tasks.is_empty() {
                    task_inbox.drain_up_to(task_window.limit())
                } else {
                    deferred_tasks
                        .drain(..deferred_tasks.len().min(task_window.limit()))
                        .collect()
                };
                // 同上的跨 inbox 定序 (慢路径)
                let tasks_first = crate::inbox::tasks_first(
                    t.first().map(|(s, _)| *s),
                    b.first().map(|(s, _)| *s),
                );
                if tasks_first {
                    deferred_requests.extend(b.drain(..));
                    b.clear();
                }
                if !b.is_empty() || !t.is_empty() || !deferred_requests.is_empty() {
                    break (b, t);
                }
                // timeout 醒来无数据: 驱动异步落盘 + 周期刷盘后继续睡
                drive_async_flush(&engine, &rt, &flush_done, 256, usize::MAX, true);
                maybe_checkpoint_vectors(
                    &engine,
                    &mut vector_indices,
                    &flush_done,
                    &mut last_vector_checkpoint,
                    shard_id,
                );
                let released = drain_pending_vector_searches(
                    &mut pending_vector_searches,
                    &reply_bus_set,
                    &mut blocked_vector_tasks,
                );
                deferred_tasks.extend(released);
                spins = 0;
                continue;
            }
            for _ in 0..4 {
                std::hint::spin_loop();
            }
        };

        // A foreground batch means a client is waiting for its reply.  Keep
        // this fact through the round: by the time the maintenance decision
        // below runs, the inbox may already look empty even though servicing
        // it just consumed a full turn.
        let served_foreground =
            !tasks.is_empty() || !batch.is_empty() || !deferred_requests.is_empty();
        let mut served_task_count = 0usize;

        rt.clone().drive_until_idle(0);
        let released = drain_pending_vector_searches(
            &mut pending_vector_searches,
            &reply_bus_set,
            &mut blocked_vector_tasks,
        );
        if !released.is_empty() {
            let mut combined = released;
            combined.append(&mut tasks);
            combined.sort_by_key(|(seq, _)| *seq);
            tasks = combined;
        }

        if last_vector_compact.elapsed() >= std::time::Duration::from_secs(30) {
            let mut e_borrow = engine.borrow_mut();
            if let Some(e) = e_borrow.as_mut()
                && let Err(err) = vector_indices.compact(e)
            {
                nlog::error!("shard", "vector compaction failed: {err}");
            }
            last_vector_compact = std::time::Instant::now();
        }

        let mut should_shutdown = false;
        let mut deferred_wal_replies: Vec<DeferredWalReply> = Vec::new();
        // deferred requests 序号最老 → 排在本轮新 drain 的请求之前 (保持全序)
        let batch: Vec<(u64, crate::request::ShardRequest)> =
            deferred_requests.drain(..).chain(batch).collect();
        for (_req_seq, req) in batch {
            match req {
                ShardRequest::Shutdown { reply } => {
                    let _ = reply.send(Ok(ShardReply::ShutdownOk));
                    should_shutdown = true;
                }
                ShardRequest::Flush { reply } => {
                    // ⭐ flush 契约: 先排空异步落盘 backlog (避免同 key 并发写)
                    drain_async_flush(&engine, &rt, &flush_done);
                    let mut e_borrow = engine.borrow_mut();
                    if let Some(e) = e_borrow.as_mut() {
                        let r = block_on_io(e.flush());
                        let _ = reply.send(match r {
                            Ok(()) => Ok(ShardReply::FlushOk),
                            Err(err) => Err(ShardErrorKind::from_storage_display(&err)),
                        });
                    } else {
                        let _ =
                            reply.send(Err(ShardErrorKind::StorageError("engine not init".into())));
                    }
                }
                ShardRequest::Batch { ops, req_id, reply } => {
                    handle_batch_request(
                        &engine,
                        &mut vector_indices,
                        &reply_sink,
                        shard_id,
                        ops,
                        req_id,
                        reply,
                    );
                }
                req => {
                    handle_request_blocking(
                        &engine,
                        req,
                        shard_id,
                        &reply_sink,
                        &mut deferred_wal_replies,
                    );
                }
            }
        }
        flush_deferred_wal_replies(&engine, &mut deferred_wal_replies, shard_id, &reply_sink);
        // ⭐ 退出完整性: break 后置到 tasks 处理之后 — Shutdown 同轮 drain 到的
        // tasks 先执行并回复, 不静默丢弃 (break 在下方 tasks 块之后).

        // ⭐ 处理 ShardTask (从 spin loop 中一起取到的)
        let task_round_start = served_foreground.then(std::time::Instant::now);
        if !tasks.is_empty() {
            served_task_count = process_task_batch(
                &engine,
                task_inbox.clone(),
                &mut vector_indices,
                &rt,
                &mut pending_vector_searches,
                &mut blocked_vector_tasks,
                &reply_bus_set,
                &mut deferred_tasks,
                tasks,
                &turn_budget,
                should_shutdown,
            );
        }

        // ⭐ Shutdown: 同轮 tasks 已处理完, 退出主循环 (随后 engine.close 做最终 flush)
        if should_shutdown {
            break;
        }

        // ⭐ 每轮循环末尾: 驱动异步落盘 (收割/spawn/周期检查/drive).
        // 磁盘 IO 在协程里并发进行, 不阻塞下一轮请求处理.
        let task_round_ns = task_round_start
            .map(|start| start.elapsed().as_nanos() as u64)
            .unwrap_or(0);
        if crate::PROBE.is_enabled() && served_foreground {
            crate::PROBE.task_round_ns.record(task_round_ns);
        }
        let backlog_after = !task_inbox.is_empty();
        if task_window.observe(served_task_count, backlog_after, task_round_ns) {
            nlog::debug!(
                "shard",
                "shard-{shard_id} adaptive task window adjusted to {} (served={served_task_count}, backlog={backlog_after}, round_ns={task_round_ns})",
                task_window.limit(),
            );
        }
        if crate::PROBE.is_enabled() && served_foreground {
            crate::PROBE.task_window.record(task_window.limit() as u64);
        }
        let (drive_budget, max_data_admission, allow_compact) =
            if served_foreground || backlog_after {
                // Completion harvest and WAL checks still run every round.  Only
                // new data-write admission is capped, and compact waits for an
                // idle turn so it cannot extend a client-facing service cycle.
                //
                // 2026-10-24 实验: 负载期债务驱动 compact (100ms 闸门) 在 1M 键
                // 随机覆写下空间无改善 (768→760 blocks) 且 p99 65→124ms,
                // 已回退. 空间放大主因是 COW 分配速率 / 页级不可复用, 不能靠
                // 调度频率解决; 后续需页级 free list 或降低 compact 单次成本.
                (
                    task_window.busy_drive_budget(),
                    FOREGROUND_DATA_ADMISSION,
                    false,
                )
            } else {
                (256, usize::MAX, true)
            };
        drive_async_flush(
            &engine,
            &rt,
            &flush_done,
            drive_budget,
            max_data_admission,
            allow_compact,
        );
        if !served_foreground && !backlog_after {
            maybe_checkpoint_vectors(
                &engine,
                &mut vector_indices,
                &flush_done,
                &mut last_vector_checkpoint,
                shard_id,
            );
        }
    }

    // ⭐ 退出完整性: 先排空异步落盘 backlog, 再 final close (flush 契约).
    drain_async_flush(&engine, &rt, &flush_done);

    // ⭐ 退出完整性: final close = drive_write_queue + flush (nowchunks → meta).
    // 用完成标志等待 (非固定预算), 保证 flush 真正做完才退出线程.
    if let Some(e) = engine.borrow_mut().take() {
        let done = std::rc::Rc::new(std::cell::RefCell::new(false));
        let done2 = done.clone();
        let close_fut = Box::pin(async move {
            if let Err(err) = e.close().await {
                nlog::error!("shard", "shard-{shard_id} close flush failed: {err}");
            }
            *done2.borrow_mut() = true;
        });
        scheduler::spawn_on(&rt, close_fut);
        while !*done.borrow() {
            rt.clone().drive_until_idle(1000);
        }
        nlog::info!("shard", "shard-{shard_id} closed (final flush done)");
    }
    if crate::PROBE.is_enabled() {
        nlog::info!(
            "shard",
            "shard-{shard_id} latency probe:\n{}",
            crate::PROBE.dump_all()
        );
    }
}

fn maybe_checkpoint_vectors(
    engine: &std::rc::Rc<std::cell::RefCell<Option<StorageEngine>>>,
    vector_indices: &mut VectorIndexManager,
    flush_done: &FlushDoneSlot,
    last_vector_checkpoint: &mut std::time::Instant,
    shard_id: usize,
) {
    let interval = std::time::Duration::from_secs(30);
    let retry = std::time::Duration::from_secs(2);
    if last_vector_checkpoint.elapsed() < interval || !flush_done.borrow().is_empty() {
        return;
    }
    let mut completed = false;
    {
        let mut e_borrow = engine.borrow_mut();
        if let Some(e) = e_borrow.as_mut() {
            match vector_indices.checkpoint_with_engine(e) {
                Ok(true) => {
                    nlog::debug!("shard", "shard-{shard_id} vector checkpoint completed");
                    completed = true;
                }
                Ok(false) => {}
                Err(err) => nlog::error!("shard", "vector WAL checkpoint failed: {err}"),
            }
        }
    }
    // A skipped or failed checkpoint must not push the next attempt out by a
    // full interval: retry shortly so vector metadata and sealed WAL do not
    // pile up until the retention cap triggers a full flush.
    *last_vector_checkpoint = if completed {
        std::time::Instant::now()
    } else {
        std::time::Instant::now()
            .checked_sub(interval)
            .map(|base| base + retry)
            .unwrap_or_else(std::time::Instant::now)
    };
}
