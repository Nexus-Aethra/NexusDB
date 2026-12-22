// ⭐ 解耦 2026-08: shard 线程主循环 + 异步落盘驱动 (从 manager.rs 拆出).
// 职责: 每 shard 独立线程的消息处理 (admin + KV ops), 异步落盘 (drive/drain).
use crate::exec_cmds::*;
use crate::manager::{FlushDone, FlushDoneSlot, ReplySink, block_on_io};
use crate::request::{
    BatchOp, BatchResult, ShardErrorKind, ShardReply, ShardRequest, ShardResponse, ShardTask,
};
use crate::router::Router;
use crate::vector_manager::VectorIndexManager;
use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex as StdMutex, mpsc};
use storage::{OpenOptions, StorageEngine};

/// Upper bound for one shard-local ordinary SET micro-batch.
///
/// A RESP pipeline is normally much smaller (the benchmark uses 16), but the
/// bound prevents a single busy connection from monopolising a shard loop or
/// producing an unbounded temporary vector.  Only adjacent tasks for the same
/// `(db, table)` are joined, so commands such as GET/DEL remain ordering
/// barriers.
const PUT_RUN_MAX: usize = 128;

/// Metadata needed to return a result after the key/value payload has been
/// handed to `StorageEngine::table_put_many`.
struct PutReply {
    conn_id: u64,
    req_id: u64,
    worker_id: u32,
    group: u32,
}

struct PendingVectorSearch {
    worker_id: u32,
    conn_id: u64,
    receiver: mpsc::Receiver<crate::request::TaskResult>,
}

fn drain_pending_vector_searches(
    pending: &mut Vec<PendingVectorSearch>,
    reply_bus_set: &crate::task_reply_bus::ReplyBusSet,
    blocked_tasks: &mut HashMap<u64, VecDeque<(u64, ShardTask)>>,
) -> Vec<(u64, ShardTask)> {
    let mut released = Vec::new();
    pending.retain(|search| match search.receiver.try_recv() {
        Ok(result) => {
            reply_bus_set.get(search.worker_id).push(result);
            if let Some(waiting) = blocked_tasks.remove(&search.conn_id) {
                released.extend(waiting);
            }
            false
        }
        Err(mpsc::TryRecvError::Empty) => true,
        Err(mpsc::TryRecvError::Disconnected) => {
            if let Some(waiting) = blocked_tasks.remove(&search.conn_id) {
                released.extend(waiting);
            }
            false
        }
    });
    released
}

/// Per-shard adaptive foreground quantum.  This is deliberately an AIMD
/// controller rather than a global queue: a hot shard should yield sooner
/// without reducing service capacity of unrelated shards.
struct AdaptiveTaskWindow {
    current: usize,
    calm_rounds: u8,
    target_round_ns: u64,
    enabled: bool,
}

/// Optional threshold for detecting one genuinely slow foreground task.  It
/// never interrupts an operation or reorders the inbox: after a slow task,
/// only the remaining FIFO suffix is served in the next turn.
struct ForegroundTurnBudget {
    budget_ns: Option<u64>,
}

impl ForegroundTurnBudget {
    fn from_env() -> Self {
        let budget_ns = std::env::var("NEXUS_FAIR_TURN_BUDGET_US")
            .ok()
            .and_then(|value| value.parse::<u64>().ok())
            .filter(|us| *us != 0)
            .map(|us| us.clamp(50, 10_000).saturating_mul(1_000));
        Self { budget_ns }
    }

    fn enabled(&self) -> bool {
        self.budget_ns.is_some()
    }

    fn task_is_long(&self, elapsed_ns: u64) -> bool {
        self.budget_ns
            .is_some_and(|budget_ns| elapsed_ns >= budget_ns)
    }
}

impl AdaptiveTaskWindow {
    const MIN: usize = 32;
    const MAX: usize = 256;
    const INITIAL: usize = 128;
    const ADDITIVE_STEP: usize = 16;
    const CALM_ROUNDS_BEFORE_INCREASE: u8 = 8;
    /// Keep one foreground event-loop turn beneath this bound.  It is the
    /// local analogue of an RTT target: a queue can be empty yet a too-large
    /// turn still delays requests arriving just after the drain.
    const TARGET_FOREGROUND_ROUND_NS: u64 = 2_000_000;
    const MIN_TARGET_FOREGROUND_ROUND_NS: u64 = 500_000;
    const MAX_TARGET_FOREGROUND_ROUND_NS: u64 = 10_000_000;

    fn from_env() -> Self {
        let target_round_ns = std::env::var("NEXUS_TASK_WINDOW_TARGET_US")
            .ok()
            .and_then(|value| value.parse::<u64>().ok())
            .map(|us| us.saturating_mul(1_000))
            .unwrap_or(Self::TARGET_FOREGROUND_ROUND_NS)
            .clamp(
                Self::MIN_TARGET_FOREGROUND_ROUND_NS,
                Self::MAX_TARGET_FOREGROUND_ROUND_NS,
            );
        Self {
            current: Self::INITIAL,
            calm_rounds: 0,
            target_round_ns,
            enabled: std::env::var("NEXUS_ADAPTIVE_TASK_WINDOW").ok().as_deref() != Some("0"),
        }
    }

    fn limit(&self) -> usize {
        self.current
    }

    /// A full service turn followed by residual work is the scheduler's
    /// equivalent of congestion: later requests are already waiting behind
    /// this quantum.  Shrink immediately; grow only after several calm turns
    /// so short bursts do not make the controller oscillate.
    fn observe(&mut self, served: usize, backlog_after: bool, round_ns: u64) -> bool {
        if !self.enabled || served == 0 {
            return false;
        }
        let before = self.current;
        let saturated = backlog_after && served >= self.current;
        let slow_round = round_ns >= self.target_round_ns;
        if saturated || slow_round {
            self.current = (self.current * 3 / 4).max(Self::MIN);
            self.calm_rounds = 0;
        } else if !backlog_after {
            self.calm_rounds = self.calm_rounds.saturating_add(1);
            if self.calm_rounds >= Self::CALM_ROUNDS_BEFORE_INCREASE {
                self.current = (self.current + Self::ADDITIVE_STEP).min(Self::MAX);
                self.calm_rounds = 0;
            }
        } else {
            self.calm_rounds = 0;
        }
        before != self.current
    }

    fn busy_drive_budget(&self) -> usize {
        // With a smaller foreground quantum, maintenance must yield sooner as
        // well.  The floor keeps async IO completion progressing under load.
        (self.current / 4).clamp(16, 32)
    }
}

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
                && e.pager_mut().flush_backlog() == 0
                && e.pager_mut().meta_all_flushed()
            {
                if let Err(err) = block_on_io(e.flush()) {
                    nlog::error!("shard", "WAL retention cap flush failed: {err}");
                }
                e.wal_drop_sealed_if_meta_flushed();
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

/// ⭐ 排空异步落盘 backlog (flush 请求/shutdown 前调用, 保证 flush() 契约).
pub(crate) fn drain_async_flush(
    engine: &std::rc::Rc<std::cell::RefCell<Option<StorageEngine>>>,
    rt: &scheduler::SchedHandle,
    flush_done: &FlushDoneSlot,
) {
    // ⭐ 2026-10-17 (审计新 P1-14): **有界** drain.
    // 旧实现无限循环: IO 持续故障时 backlog 永远排不空 (完成事件永不到达,
    // 重试无上限无退避) — shard 线程卡死在此, 整个 shard 数据面停摆.
    // 现在: 轮次/总时限双上限, 超限记 error 并返回 (backlog 留给下一轮
    // drain, 事件循环继续服务该 shard; Flush handler 后续的同步 flush 仍
    // 保证 durability).
    const MAX_ROUNDS: u32 = 1024;
    const MAX_TOTAL: std::time::Duration = std::time::Duration::from_secs(10);
    let start = std::time::Instant::now();
    let mut rounds = 0u32;
    loop {
        drive_async_flush(engine, rt, flush_done, 256, usize::MAX, true);
        let drained = {
            let mut e_borrow = engine.borrow_mut();
            match e_borrow.as_mut() {
                // ⭐ Phase M3: 含 meta backlog (due/dirty/in-flight) 才算排空
                Some(e) => e.pager_mut().total_async_backlog() == 0,
                None => true,
            }
        };
        if drained && flush_done.borrow().is_empty() {
            break;
        }
        rounds += 1;
        if rounds >= MAX_ROUNDS || start.elapsed() >= MAX_TOTAL {
            nlog::error!(
                "shard",
                "async flush backlog not draining after {} rounds / {:?} —                  leaving backlog for next cycle (possible persistent IO failure)",
                rounds,
                start.elapsed()
            );
            break;
        }
        rt.clone().drive_until_idle(1000);
    }
}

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
    let mut last_vector_wal_sync = std::time::Instant::now();
    let mut last_vector_checkpoint = std::time::Instant::now();
    let mut last_vector_compact = std::time::Instant::now();

    // ⭐ 异步落盘完成槽
    let flush_done: FlushDoneSlot = Rc::new(RefCell::new(Vec::new()));
    // Experiment switch. Read once per shard so the normal hot path pays only
    // one branch. The batch path is opt-in (`NEXUS_PUT_BATCH=1`) until a
    // representative workload demonstrates a net gain.
    let put_batching = std::env::var("NEXUS_PUT_BATCH").ok().as_deref() == Some("1");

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
        let served_foreground = !tasks.is_empty();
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

        if last_vector_wal_sync.elapsed() >= std::time::Duration::from_secs(1) {
            if let Err(err) = vector_indices.sync_wal() {
                nlog::error!("shard", "vector WAL sync failed: {err}");
            }
            last_vector_wal_sync = std::time::Instant::now();
        }
        if last_vector_checkpoint.elapsed() >= std::time::Duration::from_secs(30) {
            if let Err(err) = vector_indices.checkpoint() {
                nlog::error!("shard", "vector WAL checkpoint failed: {err}");
            }
            last_vector_checkpoint = std::time::Instant::now();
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
                        let r = match block_on_io(e.flush()) {
                            Ok(()) => vector_indices
                                .flush()
                                .map_err(|error| std::io::Error::other(error.to_string())),
                            Err(error) => Err(error),
                        };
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
                                        Some(ps) => {
                                            block_on_io(e.ensure_table_with_options(db, table, *ps))
                                        }
                                    },
                                    crate::request::BatchOp::SegmentStats { .. } => Ok(()),
                                    // ⭐ 推理地基 P1: 代际查询不涉及表, 跳过惰性建表
                                    // (它的 locator 是空 db/table, ensure_table 必失败)
                                    crate::request::BatchOp::CommitEpoch => Ok(()),
                                    crate::request::BatchOp::PutVec { db, table, .. }
                                    | crate::request::BatchOp::GetVec { db, table, .. }
                                    | crate::request::BatchOp::VecSearch { db, table, .. }
                                    | crate::request::BatchOp::DeleteVec { db, table, .. } => {
                                        block_on_io(e.ensure_vector_table_loaded(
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
                            let r = match op {
                                // ⭐ 事务批 (管理面 Batch 兼容臂; 热路径走 ShardTask)
                                BatchOp::TxnApply { ops, read_set } => {
                                    exec_txn_apply(e, ops, read_set)
                                }
                                // ⭐ M3-2: 行数估计 (只读, 表不存在=0)
                                BatchOp::EstimateRowCount { db, table } => BatchResult::RowCount(
                                    e.estimate_row_count(&db, &table).unwrap_or(0),
                                ),
                                // ⭐ 推理地基 P1: 本 shard 提交代际 (只读)
                                BatchOp::CommitEpoch => {
                                    BatchResult::CommitEpochValue(e.commit_epoch().get())
                                }
                                // ⭐ M3-4: distinct 估计 (只读)
                                BatchOp::EstimateDistinct { db, table, iids } => {
                                    BatchResult::DistinctCounts(
                                        iids.iter()
                                            .map(|iid| {
                                                e.estimate_distinct(&db, &table, *iid).unwrap_or(0)
                                            })
                                            .collect(),
                                    )
                                }
                                // ⭐ M3-5: min/max 估计 (只读)
                                BatchOp::EstimateRanges { db, table, iids } => {
                                    BatchResult::RangeBounds(
                                        iids.iter()
                                            .map(|iid| {
                                                e.estimate_range(&db, &table, *iid)
                                                    .map(|(lo, hi)| (Some(lo), Some(hi)))
                                                    .unwrap_or((None, None))
                                            })
                                            .collect(),
                                    )
                                }
                                // ⭐ Phase Scan: 列出 String user keys (跨 shard 由 ShardManager::scan 归并)
                                BatchOp::ScanKeys {
                                    db,
                                    table,
                                    start,
                                    end,
                                    prefix,
                                    limit,
                                    with_values,
                                } => exec_scan_keys(
                                    e,
                                    &db,
                                    &table,
                                    &start,
                                    &end,
                                    &prefix,
                                    limit,
                                    with_values,
                                ),
                                // ⭐ F65: 占坑 op (管理面兼容; 热路径走 ShardTask → exec_task_op)
                                op @ (BatchOp::ReserveUnique { .. }
                                | BatchOp::StealUnique { .. }
                                | BatchOp::ConfirmUnique { .. }
                                | BatchOp::ReleaseUnique { .. }
                                | BatchOp::CatalogDump { .. }
                                | BatchOp::SegmentStats { .. }
                                | BatchOp::PutVec { .. }
                                | BatchOp::GetVec { .. }
                                | BatchOp::VecSearch { .. }
                                | BatchOp::DeleteVec { .. }) => {
                                    exec_task_op(e, &mut vector_indices, op)
                                }
                                BatchOp::Put {
                                    db,
                                    table,
                                    key,
                                    val,
                                } => match block_on_io(e.table_put(&db, &table, &key, &val)) {
                                    Ok(_) => BatchResult::PutOk,
                                    Err(err) => BatchResult::Error(err.to_string()),
                                },
                                BatchOp::Get { db, table, key } => {
                                    // ⭐ Phase H: 类型感知 (hash key → WRONGTYPE)
                                    match block_on_io(e.table_get_typed(&db, &table, &key)) {
                                        Ok(v) => BatchResult::GetValue(v),
                                        Err(err) => BatchResult::Error(err.to_string()),
                                    }
                                }
                                BatchOp::Delete { db, table, key } => {
                                    // ⭐ Phase H: 类型感知 (顺带清 hash 全部行/孤儿行)
                                    match block_on_io(e.key_delete_any(&db, &table, &key)) {
                                        Ok(b) => BatchResult::DeleteExisted(b),
                                        Err(err) => BatchResult::Error(err.to_string()),
                                    }
                                }
                                BatchOp::MultiGet { db, table, keys } => {
                                    let refs: Vec<&[u8]> =
                                        keys.iter().map(|k| k.as_slice()).collect();
                                    match block_on_io(e.table_get_many(&db, &table, &refs)) {
                                        Ok(vs) => BatchResult::Values(vs),
                                        Err(err) => BatchResult::Error(err.to_string()),
                                    }
                                }
                                BatchOp::MultiPut { db, table, pairs } => {
                                    match block_on_io(e.table_put_many(&db, &table, &pairs)) {
                                        Ok(_) => BatchResult::MultiPutOk,
                                        Err(err) => BatchResult::Error(err.to_string()),
                                    }
                                }
                                BatchOp::MultiPutNx { db, table, pairs } => {
                                    exec_multiputnx(e, &db, &table, &pairs)
                                }
                                BatchOp::Incr {
                                    db,
                                    table,
                                    key,
                                    delta,
                                } => exec_incr(e, &db, &table, &key, delta),
                                BatchOp::IncrFloat {
                                    db,
                                    table,
                                    key,
                                    delta,
                                } => exec_incr_float(e, &db, &table, &key, delta),
                                BatchOp::Append {
                                    db,
                                    table,
                                    key,
                                    suffix,
                                } => exec_append(e, &db, &table, &key, &suffix),
                                BatchOp::SetNx {
                                    db,
                                    table,
                                    key,
                                    val,
                                } => exec_setnx(e, &db, &table, &key, &val),
                                BatchOp::GetDel { db, table, key } => {
                                    exec_getdel(e, &db, &table, &key)
                                }
                                BatchOp::GetSet {
                                    db,
                                    table,
                                    key,
                                    val,
                                } => exec_getset(e, &db, &table, &key, &val),
                                BatchOp::SetRange {
                                    db,
                                    table,
                                    key,
                                    offset,
                                    data,
                                } => exec_setrange(e, &db, &table, &key, offset, &data),
                                BatchOp::HSet {
                                    db,
                                    table,
                                    key,
                                    pairs,
                                } => match block_on_io(e.hash_set(&db, &table, &key, &pairs)) {
                                    Ok(n) => BatchResult::Integer(n),
                                    Err(err) => BatchResult::Error(err.to_string()),
                                },
                                BatchOp::HSetNx {
                                    db,
                                    table,
                                    key,
                                    field,
                                    val,
                                } => {
                                    match block_on_io(
                                        e.hash_set_nx(&db, &table, &key, &field, &val),
                                    ) {
                                        Ok(n) => BatchResult::Integer(n),
                                        Err(err) => BatchResult::Error(err.to_string()),
                                    }
                                }
                                BatchOp::HGet {
                                    db,
                                    table,
                                    key,
                                    field,
                                } => match block_on_io(e.hash_get(&db, &table, &key, &field)) {
                                    Ok(v) => BatchResult::GetValue(v),
                                    Err(err) => BatchResult::Error(err.to_string()),
                                },
                                BatchOp::HMGet {
                                    db,
                                    table,
                                    key,
                                    fields,
                                } => {
                                    match block_on_io(e.hash_get_many(&db, &table, &key, &fields)) {
                                        Ok(vs) => BatchResult::Values(vs),
                                        Err(err) => BatchResult::Error(err.to_string()),
                                    }
                                }
                                BatchOp::HDel {
                                    db,
                                    table,
                                    key,
                                    fields,
                                } => match block_on_io(e.hash_del(&db, &table, &key, &fields)) {
                                    Ok(n) => BatchResult::Integer(n),
                                    Err(err) => BatchResult::Error(err.to_string()),
                                },
                                BatchOp::HLen { db, table, key } => {
                                    match block_on_io(e.hash_len(&db, &table, &key)) {
                                        Ok(n) => BatchResult::Integer(n),
                                        Err(err) => BatchResult::Error(err.to_string()),
                                    }
                                }
                                BatchOp::HGetAll { db, table, key } => {
                                    match block_on_io(e.hash_get_all(&db, &table, &key)) {
                                        Ok(ps) => BatchResult::Pairs(ps),
                                        Err(err) => BatchResult::Error(err.to_string()),
                                    }
                                }
                                BatchOp::HIncrBy {
                                    db,
                                    table,
                                    key,
                                    field,
                                    delta,
                                } => exec_hincrby(e, &db, &table, &key, &field, delta),
                                BatchOp::HIncrByFloat {
                                    db,
                                    table,
                                    key,
                                    field,
                                    delta,
                                } => exec_hincrbyfloat(e, &db, &table, &key, &field, delta),
                                BatchOp::SAdd {
                                    db,
                                    table,
                                    key,
                                    members,
                                } => match block_on_io(e.set_add(&db, &table, &key, &members)) {
                                    Ok(n) => BatchResult::Integer(n),
                                    Err(err) => BatchResult::Error(err.to_string()),
                                },
                                BatchOp::SRem {
                                    db,
                                    table,
                                    key,
                                    members,
                                } => match block_on_io(e.set_rem(&db, &table, &key, &members)) {
                                    Ok(n) => BatchResult::Integer(n),
                                    Err(err) => BatchResult::Error(err.to_string()),
                                },
                                BatchOp::SIsMember {
                                    db,
                                    table,
                                    key,
                                    member,
                                } => {
                                    match block_on_io(e.set_is_member(&db, &table, &key, &member)) {
                                        Ok(b) => BatchResult::Integer(i64::from(b)),
                                        Err(err) => BatchResult::Error(err.to_string()),
                                    }
                                }
                                BatchOp::SCard { db, table, key } => {
                                    match block_on_io(e.set_card(&db, &table, &key)) {
                                        Ok(n) => BatchResult::Integer(n),
                                        Err(err) => BatchResult::Error(err.to_string()),
                                    }
                                }
                                BatchOp::SMembers { db, table, key } => {
                                    match block_on_io(e.set_members(&db, &table, &key)) {
                                        Ok(ms) => BatchResult::Members(ms),
                                        Err(err) => BatchResult::Error(err.to_string()),
                                    }
                                }
                                BatchOp::SPop { db, table, key } => exec_spop(e, &db, &table, &key),
                                BatchOp::SRandMember { db, table, key } => {
                                    match block_on_io(e.set_pick_one(&db, &table, &key)) {
                                        Ok(m) => BatchResult::Members(m.into_iter().collect()),
                                        Err(err) => BatchResult::Error(err.to_string()),
                                    }
                                }
                                BatchOp::LPush {
                                    db,
                                    table,
                                    key,
                                    values,
                                    left,
                                } => {
                                    match block_on_io(e.list_push(&db, &table, &key, &values, left))
                                    {
                                        Ok(n) => BatchResult::Integer(n),
                                        Err(err) => BatchResult::Error(err.to_string()),
                                    }
                                }
                                BatchOp::LPop {
                                    db,
                                    table,
                                    key,
                                    left,
                                    count,
                                } => exec_lpop(e, &db, &table, &key, left, count as usize),
                                BatchOp::LLen { db, table, key } => {
                                    match block_on_io(e.list_len(&db, &table, &key)) {
                                        Ok(n) => BatchResult::Integer(n),
                                        Err(err) => BatchResult::Error(err.to_string()),
                                    }
                                }
                                BatchOp::LRange {
                                    db,
                                    table,
                                    key,
                                    start,
                                    end,
                                } => exec_lrange(e, &db, &table, &key, start, end),
                                BatchOp::LIndex {
                                    db,
                                    table,
                                    key,
                                    idx,
                                } => match block_on_io(e.list_index(&db, &table, &key, idx)) {
                                    Ok(v) => BatchResult::GetValue(v),
                                    Err(err) => BatchResult::Error(err.to_string()),
                                },
                                BatchOp::LSet {
                                    db,
                                    table,
                                    key,
                                    idx,
                                    val,
                                } => exec_lset(e, &db, &table, &key, idx, &val),
                                BatchOp::ZAdd {
                                    db,
                                    table,
                                    key,
                                    pairs,
                                } => match block_on_io(e.zset_add(&db, &table, &key, &pairs)) {
                                    Ok(n) => BatchResult::Integer(n),
                                    Err(err) => BatchResult::Error(err.to_string()),
                                },
                                BatchOp::ZRem {
                                    db,
                                    table,
                                    key,
                                    members,
                                } => match block_on_io(e.zset_rem(&db, &table, &key, &members)) {
                                    Ok(n) => BatchResult::Integer(n),
                                    Err(err) => BatchResult::Error(err.to_string()),
                                },
                                BatchOp::ZScore {
                                    db,
                                    table,
                                    key,
                                    member,
                                } => match block_on_io(e.zset_score(&db, &table, &key, &member)) {
                                    Ok(s) => BatchResult::OptMember(s.map(fmt_score)),
                                    Err(err) => BatchResult::Error(err.to_string()),
                                },
                                BatchOp::ZCard { db, table, key } => {
                                    match block_on_io(e.zset_card(&db, &table, &key)) {
                                        Ok(n) => BatchResult::Integer(n),
                                        Err(err) => BatchResult::Error(err.to_string()),
                                    }
                                }
                                BatchOp::ZIncrBy {
                                    db,
                                    table,
                                    key,
                                    delta,
                                    member,
                                } => {
                                    match block_on_io(
                                        e.zset_incr(&db, &table, &key, delta, &member),
                                    ) {
                                        Ok(s) => BatchResult::Double(s),
                                        Err(err) => BatchResult::Error(err.to_string()),
                                    }
                                }
                                BatchOp::ZRange {
                                    db,
                                    table,
                                    key,
                                    start,
                                    end,
                                    rev,
                                    withscores,
                                } => {
                                    match block_on_io(
                                        e.zset_range(&db, &table, &key, start, end, rev),
                                    ) {
                                        Ok(rows) => {
                                            BatchResult::Members(zrows_to_members(rows, withscores))
                                        }
                                        Err(err) => BatchResult::Error(err.to_string()),
                                    }
                                }
                                BatchOp::ZRangeByScore {
                                    db,
                                    table,
                                    key,
                                    min,
                                    max,
                                    withscores,
                                } => {
                                    match block_on_io(
                                        e.zset_range_by_score(&db, &table, &key, min, max),
                                    ) {
                                        Ok(rows) => {
                                            BatchResult::Members(zrows_to_members(rows, withscores))
                                        }
                                        Err(err) => BatchResult::Error(err.to_string()),
                                    }
                                }
                                BatchOp::ZRank {
                                    db,
                                    table,
                                    key,
                                    member,
                                    rev,
                                } => {
                                    match block_on_io(e.zset_rank(&db, &table, &key, &member, rev))
                                    {
                                        Ok(Some(r)) => BatchResult::Integer(r),
                                        Ok(None) => BatchResult::OptMember(None),
                                        Err(err) => BatchResult::Error(err.to_string()),
                                    }
                                }
                                BatchOp::ZCount {
                                    db,
                                    table,
                                    key,
                                    min,
                                    max,
                                } => {
                                    match block_on_io(
                                        e.zset_range_by_score(&db, &table, &key, min, max),
                                    ) {
                                        Ok(rows) => BatchResult::Integer(rows.len() as i64),
                                        Err(err) => BatchResult::Error(err.to_string()),
                                    }
                                }
                                BatchOp::ZMScore {
                                    db,
                                    table,
                                    key,
                                    members,
                                } => {
                                    match block_on_io(e.zset_mscore(&db, &table, &key, &members)) {
                                        Ok(scores) => BatchResult::Values(
                                            scores.into_iter().map(|s| s.map(fmt_score)).collect(),
                                        ),
                                        Err(err) => BatchResult::Error(err.to_string()),
                                    }
                                }
                                BatchOp::ZPop {
                                    db,
                                    table,
                                    key,
                                    rev,
                                    count,
                                } => {
                                    match block_on_io(e.zset_pop(
                                        &db,
                                        &table,
                                        &key,
                                        rev,
                                        count as usize,
                                    )) {
                                        Ok(rows) => {
                                            BatchResult::Members(zrows_to_members(rows, true))
                                        }
                                        Err(err) => BatchResult::Error(err.to_string()),
                                    }
                                }
                                BatchOp::SMisMember {
                                    db,
                                    table,
                                    key,
                                    members,
                                } => {
                                    match block_on_io(e.set_mismember(&db, &table, &key, &members))
                                    {
                                        Ok(bs) => BatchResult::IntList(
                                            bs.into_iter().map(i64::from).collect(),
                                        ),
                                        Err(err) => BatchResult::Error(err.to_string()),
                                    }
                                }
                                BatchOp::SPopN {
                                    db,
                                    table,
                                    key,
                                    count,
                                } => {
                                    match block_on_io(e.set_pop_n(
                                        &db,
                                        &table,
                                        &key,
                                        count as usize,
                                    )) {
                                        Ok(ms) => BatchResult::Members(ms),
                                        Err(err) => BatchResult::Error(err.to_string()),
                                    }
                                }
                                BatchOp::SRandCount {
                                    db,
                                    table,
                                    key,
                                    count,
                                } => {
                                    match block_on_io(e.set_rand_n(
                                        &db,
                                        &table,
                                        &key,
                                        count as usize,
                                    )) {
                                        Ok(ms) => BatchResult::Members(ms),
                                        Err(err) => BatchResult::Error(err.to_string()),
                                    }
                                }
                                BatchOp::HRandField {
                                    db,
                                    table,
                                    key,
                                    count,
                                    ..
                                } => {
                                    match block_on_io(e.hash_rand(
                                        &db,
                                        &table,
                                        &key,
                                        count as usize,
                                    )) {
                                        Ok(ps) => BatchResult::Pairs(ps),
                                        Err(err) => BatchResult::Error(err.to_string()),
                                    }
                                }
                                BatchOp::LRem {
                                    db,
                                    table,
                                    key,
                                    count,
                                    val,
                                } => {
                                    match block_on_io(e.list_rem(&db, &table, &key, count, &val)) {
                                        Ok(n) => BatchResult::Integer(n),
                                        Err(err) => BatchResult::Error(err.to_string()),
                                    }
                                }
                                BatchOp::LTrim {
                                    db,
                                    table,
                                    key,
                                    start,
                                    stop,
                                } => {
                                    match block_on_io(e.list_trim(&db, &table, &key, start, stop)) {
                                        Ok(()) => BatchResult::Integer(1),
                                        Err(err) => BatchResult::Error(err.to_string()),
                                    }
                                }
                                BatchOp::LPos {
                                    db,
                                    table,
                                    key,
                                    val,
                                    rank,
                                    count,
                                } => exec_lpos(e, &db, &table, &key, &val, rank, count),
                                BatchOp::LInsert {
                                    db,
                                    table,
                                    key,
                                    before,
                                    pivot,
                                    val,
                                } => {
                                    match block_on_io(
                                        e.list_insert(&db, &table, &key, before, &pivot, &val),
                                    ) {
                                        Ok(n) => BatchResult::Integer(n),
                                        Err(err) => BatchResult::Error(err.to_string()),
                                    }
                                }
                                BatchOp::SetBit {
                                    db,
                                    table,
                                    key,
                                    offset,
                                    bit,
                                } => exec_setbit(e, &db, &table, &key, offset, bit),
                                // ---- ⭐ Q5: SQL row 表 ----
                                BatchOp::RowPut {
                                    db,
                                    table,
                                    pk,
                                    values,
                                } => exec_row_put(e, &db, &table, &pk, &values),
                                BatchOp::RowInsert {
                                    db,
                                    table,
                                    pk,
                                    values,
                                } => exec_row_insert(e, &db, &table, &pk, &values),
                                BatchOp::RowGet { db, table, pk } => {
                                    match block_on_io(e.row_get(&db, &table, &pk)) {
                                        Ok(v) => BatchResult::GetValue(v),
                                        Err(err) => BatchResult::Error(err.to_string()),
                                    }
                                }
                                BatchOp::RowDelete { db, table, pk } => {
                                    match block_on_io(e.row_delete(&db, &table, &pk)) {
                                        Ok(existed) => BatchResult::DeleteExisted(existed),
                                        Err(err) => BatchResult::Error(err.to_string()),
                                    }
                                }
                                BatchOp::RowUpdate {
                                    db,
                                    table,
                                    pk,
                                    sets,
                                } => match block_on_io(e.row_update(&db, &table, &pk, &sets)) {
                                    Ok(updated) => BatchResult::DeleteExisted(updated),
                                    Err(err) => BatchResult::Error(err.to_string()),
                                },
                                BatchOp::RowUnset {
                                    db,
                                    table,
                                    pk,
                                    cols,
                                } => match block_on_io(e.row_unset(&db, &table, &pk, &cols)) {
                                    Ok(changed) => BatchResult::Integer(changed),
                                    Err(err) => BatchResult::Error(err.to_string()),
                                },
                                BatchOp::RowSetNx {
                                    db,
                                    table,
                                    pk,
                                    col,
                                    val,
                                } => match block_on_io(e.row_set_nx(&db, &table, &pk, col, val)) {
                                    Ok(set) => BatchResult::Integer(i64::from(set)),
                                    Err(err) => BatchResult::Error(err.to_string()),
                                },
                                BatchOp::RowPatchUpsert {
                                    db,
                                    table,
                                    pk,
                                    sets,
                                    insert_values,
                                } => match block_on_io(e.row_patch_upsert(
                                    &db,
                                    &table,
                                    &pk,
                                    &sets,
                                    &insert_values,
                                )) {
                                    Ok(added) => BatchResult::Integer(added),
                                    Err(err) => BatchResult::Error(err.to_string()),
                                },
                                BatchOp::RowIncr {
                                    db,
                                    table,
                                    pk,
                                    col,
                                    delta,
                                } => match block_on_io(e.row_incr(&db, &table, &pk, col, delta)) {
                                    Ok(storage::row::ColValue::I64(v)) => BatchResult::Integer(v),
                                    Ok(storage::row::ColValue::F64(v)) => BatchResult::Double(v),
                                    Ok(_) => BatchResult::Error(
                                        "row increment returned non-numeric value".into(),
                                    ),
                                    Err(err) => BatchResult::Error(err.to_string()),
                                },
                                BatchOp::DropTableOp { db, table } => {
                                    match block_on_io(e.drop_table_sql(&db, &table)) {
                                        Ok(_) => {
                                            vector_indices.drop_table(&db, &table);
                                            BatchResult::PutOk
                                        }
                                        Err(err) => BatchResult::Error(err.to_string()),
                                    }
                                }
                                BatchOp::TableScan { db, table, limit } => {
                                    exec_table_scan(e, &db, &table, limit)
                                }
                                BatchOp::ScanFiltered {
                                    db,
                                    table,
                                    preds,
                                    proj,
                                    index_hint,
                                    key_set_hint,
                                    limit,
                                } => exec_scan_filtered(
                                    e,
                                    &db,
                                    &table,
                                    &preds,
                                    &proj,
                                    index_hint.as_ref(),
                                    key_set_hint.as_ref(),
                                    limit,
                                ),
                                BatchOp::ScanFilteredRows {
                                    db,
                                    table,
                                    index_hint,
                                    limit,
                                } => exec_scan_filtered_rows(
                                    e,
                                    &db,
                                    &table,
                                    index_hint.as_ref(),
                                    limit,
                                ),
                                BatchOp::IndexScan {
                                    db,
                                    table,
                                    iid,
                                    lo,
                                    hi,
                                    limit,
                                    with_rows,
                                } => exec_index_scan(
                                    e,
                                    &db,
                                    &table,
                                    iid,
                                    lo.as_ref(),
                                    hi.as_ref(),
                                    limit,
                                    with_rows,
                                ),
                                BatchOp::SetSchemaOp {
                                    db, table, bytes, ..
                                } => exec_set_schema(e, &db, &table, &bytes),
                                BatchOp::GetSchemaOp { db, table } => {
                                    exec_get_schema(e, &db, &table)
                                }
                            };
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
                        let _ =
                            reply.send(Err(ShardErrorKind::StorageError("engine not init".into())));
                    }
                }
                req => {
                    handle_request_blocking(&engine, req, shard_id, &reply_sink);
                }
            }
        }
        // ⭐ 退出完整性: break 后置到 tasks 处理之后 — Shutdown 同轮 drain 到的
        // tasks 先执行并回复, 不静默丢弃 (break 在下方 tasks 块之后).

        // ⭐ 处理 ShardTask (从 spin loop 中一起取到的)
        let task_round_start = served_foreground.then(std::time::Instant::now);
        if !tasks.is_empty() {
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
                    let task_start = (crate::PROBE.is_enabled() || turn_budget.enabled())
                        .then(std::time::Instant::now);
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
                            let result = if let Err(err) = block_on_io(e.ensure_table(&db, &table))
                            {
                                crate::request::BatchResult::Error(err.to_string())
                            } else {
                                exec_task_op(
                                    e,
                                    &mut vector_indices,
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
                                    Some(ps) => {
                                        block_on_io(e.ensure_table_with_options(db, table, *ps))
                                    }
                                },
                                crate::request::BatchOp::PutVec { db, table, .. }
                                | crate::request::BatchOp::GetVec { db, table, .. }
                                | crate::request::BatchOp::VecSearch { db, table, .. }
                                | crate::request::BatchOp::DeleteVec { db, table, .. } => {
                                    block_on_io(e.ensure_vector_table_loaded(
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
                        let future =
                            vector_indices.search_future(e, db.as_ref(), table.as_ref(), &request);
                        let (sender, receiver) = mpsc::channel();
                        blocked_vector_tasks.entry(conn_id).or_default();
                        let wake_inbox = task_inbox.clone();
                        scheduler::spawn_on(&rt, async move {
                            let result = match future.await {
                                Ok(candidates) => {
                                    crate::request::BatchResult::VecSearchResults(candidates)
                                }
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
                    let result = exec_task_op(e, &mut vector_indices, op);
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

#[cfg(test)]
mod adaptive_window_tests {
    use super::AdaptiveTaskWindow;

    fn window(current: usize) -> AdaptiveTaskWindow {
        AdaptiveTaskWindow {
            current,
            calm_rounds: 0,
            target_round_ns: AdaptiveTaskWindow::TARGET_FOREGROUND_ROUND_NS,
            enabled: true,
        }
    }

    #[test]
    fn full_round_with_backlog_multiplicatively_reduces_window() {
        let mut w = window(128);
        assert!(w.observe(128, true, 1));
        assert_eq!(w.limit(), 96);
        assert_eq!(w.busy_drive_budget(), 24);
    }

    #[test]
    fn calm_rounds_additively_recover_window() {
        let mut w = window(64);
        for _ in 0..7 {
            assert!(!w.observe(8, false, 1));
        }
        assert!(w.observe(8, false, 1));
        assert_eq!(w.limit(), 80);
    }

    #[test]
    fn window_obeys_bounds_and_disable_switch() {
        let mut w = window(AdaptiveTaskWindow::MIN);
        assert!(!w.observe(AdaptiveTaskWindow::MIN, true, 1));
        assert_eq!(w.limit(), AdaptiveTaskWindow::MIN);

        w.enabled = false;
        assert!(!w.observe(usize::MAX, true, 1));
        assert_eq!(w.limit(), AdaptiveTaskWindow::MIN);
    }

    #[test]
    fn slow_round_reduces_window_without_residual_backlog() {
        let mut w = window(128);
        assert!(w.observe(8, false, w.target_round_ns));
        assert_eq!(w.limit(), 96);
    }
}
