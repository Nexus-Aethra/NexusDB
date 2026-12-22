// shard 异步落盘驱动与收割（从 shard_thread.rs 拆出）。
use super::*;

pub(crate) fn drive_async_flush(
    engine: &std::rc::Rc<std::cell::RefCell<Option<StorageEngine>>>,
    rt: &scheduler::SchedHandle,
    flush_done: &FlushDoneSlot,
    drive_budget: usize,
    max_data_admission: usize,
    allow_compact: bool,
) {
    // ⭐ DIAG: NLOG_NO_FLUSH=1 禁用异步落盘 (定位数据丢失根因)
    if std::env::var("NLOG_NO_FLUSH").is_ok_and(|v| v == "1") {
        // Keep scheduler-only work (for example async vector search) moving
        // while flush admission remains disabled.
        rt.clone().drive_until_idle(16);
        return;
    }
    let round_start = std::time::Instant::now();
    {
        let mut e_borrow = engine.borrow_mut();
        if let Some(e) = e_borrow.as_mut() {
            // a. 收割上轮完成的落盘 (data: 成功入 chunk_list, 失败回 pending;
            //    meta: 清 in-flight, 全部确认后 persist pid.state)
            let harvest_start = crate::PROBE.is_enabled().then(std::time::Instant::now);
            for done in flush_done.borrow_mut().drain(..) {
                let cor_start = std::time::Instant::now();
                match done {
                    FlushDone::Data(key, result) => {
                        if let Err(err) = e.pager_mut().complete_flush(key, result) {
                            nlog::error!("shard", "chunk flush failed (requeued): {err}");
                        }
                    }
                    FlushDone::Meta(window, sub_start, sub_len, result) => {
                        if let Err(ref err) = result {
                            nlog::error!(
                                "shard",
                                "meta subrange (w{window},s{sub_start},n{sub_len}) flush failed (will retry): {err}"
                            );
                        }
                        e.pager_mut()
                            .complete_meta_flush(window, sub_start, sub_len, result);
                        // ⭐ WAL (F60): meta 全部持久化 → sealed 段可删
                        e.wal_drop_sealed_if_meta_flushed();
                    }
                    // ⭐ meta log (实验): append / merge 收割
                    FlushDone::MetaLog(bundle, log_result, mate_result) => {
                        if let Err(ref err) = log_result {
                            nlog::error!("shard", "meta log append failed (will retry): {err}");
                        }
                        if let Err(ref err) = mate_result {
                            nlog::warn!("shard", "meta log merge failed (will retry): {err}");
                        }
                        let log_ok = log_result.is_ok();
                        let bundle = *bundle;
                        if let Some(m) = bundle.merge {
                            e.pager_mut().complete_meta_merge(m, log_ok, mate_result);
                        } else if let Some(l) = bundle.log {
                            e.pager_mut().complete_meta_log_append(l, log_result);
                        }
                        // ⭐ WAL (F60): pending 全部进日志 → sealed 段可删
                        e.wal_drop_sealed_if_meta_flushed();
                    }
                    // ⭐ G2 阶段 2 (同步): meta 判活 → 组装写作业 → 低优先级协程写盘
                    FlushDone::CompactRead(done) => {
                        if let Some(wj) = e.pager_mut().analyze_compact_read(done) {
                            let done = flush_done.clone();
                            scheduler::spawn_on_low(
                                rt,
                                Box::pin(async move {
                                    // fresh dst 整 chunk 写 / 常规 dst 死槽批写
                                    let r = wj.execute().await;
                                    done.borrow_mut()
                                        .push(FlushDone::CompactWrite(wj.dst, wj.src, wj.moves, r));
                                }),
                            );
                        }
                    }
                    // ⭐ G2 阶段 3 (同步): CAS 提交 (防回滚并发 COW 写)
                    FlushDone::CompactWrite(dst, src, moves, result) => {
                        if let Err(ref err) = result {
                            nlog::warn!("shard", "compact write failed (will retry): {err}");
                        }
                        e.pager_mut().complete_compact(dst, src, moves, result);
                    }
                    FlushDone::ChunkPromotion(key, result) => {
                        e.pager_mut().complete_chunk_promotion(key, result);
                    }
                }
                if crate::PROBE.is_enabled() {
                    crate::PROBE
                        .sync_write_coroutine_ns
                        .record(cor_start.elapsed().as_nanos() as u64);
                }
            }
            if let Some(start) = harvest_start {
                crate::PROBE
                    .flush_harvest_ns
                    .record(start.elapsed().as_nanos() as u64);
            }
            // b. 提交新作业: 同步入队 + spawn 协程 (SQE 在首次 poll 时提交)
            // Phase C: 按 file 成批, 每批 write ×N + fsync ×1 (长尾对症)
            let data_admission_start = crate::PROBE.is_enabled().then(std::time::Instant::now);
            let batches = e.pager_mut().take_flush_batches_limited(max_data_admission);
            if crate::PROBE.is_enabled() && !batches.is_empty() {
                let inflight = e.pager_mut().flush_backlog();
                crate::PROBE
                    .in_flight_peak
                    .fetch_max(inflight as u64, std::sync::atomic::Ordering::Relaxed);
            }
            for batch in batches {
                let done = flush_done.clone();
                scheduler::spawn_on(
                    rt,
                    Box::pin(async move {
                        let items: Vec<(storage::PageKey, &[u8])> = batch
                            .items
                            .iter()
                            .map(|(k, b)| (*k, b.as_slice()))
                            .collect();
                        let r = batch.io.write_chunks_batch(&batch.dir, &items).await;
                        drop(items);
                        // 逐 key push 完成槽 (io::Error 不可 Clone, 用 msg 重建)
                        let mut slot = done.borrow_mut();
                        match r {
                            Ok(()) => {
                                for (key, _) in &batch.items {
                                    slot.push(FlushDone::Data(*key, Ok(())));
                                }
                            }
                            Err(err) => {
                                let msg = err.to_string();
                                for (key, _) in &batch.items {
                                    slot.push(FlushDone::Data(
                                        *key,
                                        Err(std::io::Error::other(msg.clone())),
                                    ));
                                }
                            }
                        }
                    }),
                );
            }
            if let Some(start) = data_admission_start {
                crate::PROBE
                    .flush_data_admission_ns
                    .record(start.elapsed().as_nanos() as u64);
            }
            // b2. ⭐ Phase M3: meta window 异步刷盘 (data backlog 排空后才取得到批,
            // data→meta 顺序不变; fsync 在协程里, 主循环零阻塞)
            let meta_admission_start = crate::PROBE.is_enabled().then(std::time::Instant::now);
            if let Some(mb) = e.pager_mut().take_meta_flush_batch() {
                let done = flush_done.clone();
                scheduler::spawn_on(
                    rt,
                    Box::pin(async move {
                        let items: Vec<(u64, &[u8])> = mb
                            .items
                            .iter()
                            .map(|it| (it.offset(), it.bytes.as_slice()))
                            .collect();
                        let r = mb.io.write_mate_windows(&mb.mate_path, &items).await;
                        drop(items);
                        let mut slot = done.borrow_mut();
                        match r {
                            Ok(()) => {
                                for it in &mb.items {
                                    slot.push(FlushDone::Meta(
                                        it.window,
                                        it.sub_start,
                                        it.sub_len,
                                        Ok(()),
                                    ));
                                }
                            }
                            Err(err) => {
                                let msg = err.to_string();
                                for it in &mb.items {
                                    slot.push(FlushDone::Meta(
                                        it.window,
                                        it.sub_start,
                                        it.sub_len,
                                        Err(std::io::Error::other(msg.clone())),
                                    ));
                                }
                            }
                        }
                    }),
                );
            }
            if let Some(start) = meta_admission_start {
                crate::PROBE
                    .flush_meta_admission_ns
                    .record(start.elapsed().as_nanos() as u64);
            }
            // b2b. ⭐ meta log (实验): pending → 日志追加 (1s 节奏) 或
            // 日志 + mate 合并 (10s / 32MB). 单在飞作业保证追加顺序 = 文件顺序.
            if let Some(job) = e.pager_mut().take_meta_log_job() {
                let done = flush_done.clone();
                scheduler::spawn_on(
                    rt,
                    Box::pin(async move {
                        let log_done = job.log.as_ref().map(|b| b.done_info());
                        let is_merge = job.merge.is_some();
                        let (merge_items, merge_segments) = match &job.merge {
                            Some(m) => (
                                m.items
                                    .iter()
                                    .map(|it| (it.window, it.sub_start, it.sub_len))
                                    .collect::<Vec<_>>(),
                                m.segments.clone(),
                            ),
                            None => (Vec::new(), Vec::new()),
                        };
                        let log_r = if let Some(b) = &job.log {
                            job.io.write_log_append(&b.path, b.offset, &b.bytes).await
                        } else {
                            Ok(())
                        };
                        let mate_r = if let Some(m) = &job.merge {
                            if log_r.is_ok() {
                                let items: Vec<(u64, &[u8])> = m
                                    .items
                                    .iter()
                                    .map(|it| (it.offset(), it.bytes.as_slice()))
                                    .collect();
                                job.io.write_mate_windows(&m.mate_path, &items).await
                            } else {
                                // 日志没落盘时 mate 绝不能前进 (否则 mate 领先 log)
                                Err(std::io::Error::other(
                                    "meta log append failed; mate merge skipped",
                                ))
                            }
                        } else {
                            Ok(())
                        };
                        let bundle = if is_merge {
                            storage::pager::MetaLogDoneBundle {
                                log: None,
                                merge: Some(storage::meta_cache::MetaMergeDone {
                                    log: log_done,
                                    items: merge_items,
                                    segments: merge_segments,
                                    promote_prefix: job
                                        .merge
                                        .as_ref()
                                        .map_or(0, |m| m.promote_prefix),
                                }),
                            }
                        } else {
                            storage::pager::MetaLogDoneBundle {
                                log: log_done,
                                merge: None,
                            }
                        };
                        done.borrow_mut()
                            .push(FlushDone::MetaLog(Box::new(bundle), log_r, mate_r));
                    }),
                );
            }
            // b3. ⭐ G2: 空闲段发起 chunk compact (低优先级协程读 dst+src 字节;
            // 判活用 header 候选 + meta 点查, 零全扫).
            // 触发条件: data backlog == 0; start_compact 内部节流 + 至多 1 个在飞.
            let compact_admission_start = crate::PROBE.is_enabled().then(std::time::Instant::now);
            if allow_compact
                && e.pager_mut().flush_backlog() == 0
                && let Some(rj) = e.pager_mut().start_compact()
            {
                let done = flush_done.clone();
                scheduler::spawn_on_low(
                    rt,
                    Box::pin(async move {
                        // ⭐ 只读 src 活页 (16KB/页): 布局已在 start_compact
                        // 扫描 meta 得到, 不再读整 1MB chunk.
                        let mut pages = Vec::with_capacity(rj.layout.src_live.len());
                        let mut err = None;
                        for (_, pid, slot) in &rj.layout.src_live {
                            let key = storage::PageKey {
                                file_id: pid.file_id(),
                                chunk_idx: pid.chunk_idx(),
                            };
                            match rj.io.read_page(&rj.dir, key, *slot, rj.page_size).await {
                                Ok(bytes) => pages.push((*slot, bytes)),
                                Err(e) => {
                                    err = Some(e);
                                    break;
                                }
                            }
                        }
                        let r = match err {
                            Some(e) => Err(e),
                            None => Ok(pages),
                        };
                        done.borrow_mut().push(FlushDone::CompactRead(
                            storage::pager::CompactReadDone {
                                dst: rj.dst,
                                src: rj.src,
                                dst_fresh: rj.dst_fresh,
                                layout: rj.layout,
                                items: r,
                            },
                        ));
                    }),
                );
            }
            if let Some(start) = compact_admission_start {
                crate::PROBE
                    .flush_compact_admission_ns
                    .record(start.elapsed().as_nanos() as u64);
            }
            // Page misses request promotion through the unified cache.  Once
            // locality is established the read is submitted immediately, but
            // no client task awaits it.  There is at most one promotion per
            // shard, so it cannot become an unbounded competing IO stream.
            if let Some(job) = e.pager_mut().take_chunk_promotion() {
                let done = flush_done.clone();
                scheduler::spawn_on(
                    rt,
                    Box::pin(async move {
                        let result = job.io.read_page_chunk(&job.dir, job.key).await;
                        // Publishing is a short in-memory operation.  Put it
                        // ahead of ordinary maintenance so requests in the
                        // next service turn can use the freshly cached chunk.
                        done.borrow_mut()
                            .insert(0, FlushDone::ChunkPromotion(job.key, result));
                    }),
                );
            }
            // c. 周期/计数刷盘 (内部守卫: 有 in-flight/pending 时自动推迟)
            let pf_start = std::time::Instant::now();
            let pf = block_on_io(e.pager_mut().maybe_periodic_flush());
            // ⭐ WAL (F60): 刷盘快照已入队 → 同轮内 seal 当前段 (无并发写间隙;
            // 段覆盖记录 ⊆ 快照内容, meta 全部落盘后删)
            if matches!(pf, Ok(true)) {
                e.wal_seal();
            }
            // ⭐ WAL (F60): periodic 档每 1s 落盘+fsync (丢失窗口 10s → ~1s)
            if let Err(err) = block_on_io(e.wal_periodic_tick()) {
                nlog::error!("shard", "WAL periodic sync failed: {err}");
            }
            // ⭐ Phase 2: background tombstone purge + segment compaction.
            if let Err(err) = block_on_io(e.maybe_segment_maintenance()) {
                nlog::error!("shard", "segment maintenance failed: {err}");
            }
            // ⭐ P0: nowchunks 驻留页阻止删 sealed WAL; 超过保留上限时
            // 强制一次全量 flush (nowchunks+meta) 再删段, 避免 WAL 无限增长.
            if e.wal_sealed_bytes() >= storage::wal::WAL_SEALED_RETAIN_CAP_BYTES
                && e.pager_mut().total_async_backlog() == 0
            {
                match block_on_io(e.flush()) {
                    Ok(()) => e.wal_drop_sealed_if_meta_flushed(),
                    Err(err) => {
                        nlog::error!("shard", "WAL retention cap flush failed: {err}");
                    }
                }
            }
            if crate::PROBE.is_enabled() {
                crate::PROBE
                    .block_on_io_ns
                    .record(pf_start.elapsed().as_nanos() as u64);
            }
        }
    }
    // d. 推进落盘协程 (提交 SQE / 收割 CQE / 完成时 push 完成槽)
    let di_start = std::time::Instant::now();
    rt.clone().drive_until_idle(drive_budget);
    if crate::PROBE.is_enabled() {
        crate::PROBE
            .drive_until_idle_ns
            .record(di_start.elapsed().as_nanos() as u64);
        crate::PROBE
            .drive_round_ns
            .record(round_start.elapsed().as_nanos() as u64);
    }
}
