// WorkerManager impl 子模块：lifecycle。
use super::now_ms;
use super::runtime::{spawn_worker_thread, supervisor_loop};
use super::*;

impl WorkerManager {
    pub(crate) fn new(
        config: &crate::server::NetworkServerConfig,
        base_worker_id: u32,
        scale: WorkerScaleConfig,
    ) -> std::io::Result<Arc<Self>> {
        scale
            .validate(config.worker_count)
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidInput, e))?;
        let min_workers = scale.effective_min(config.worker_count);
        let max_workers = scale.effective_max(config.worker_count);
        if base_worker_id
            .checked_add(u32::try_from(max_workers.saturating_sub(1)).unwrap_or(u32::MAX))
            .is_none()
        {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "worker_id_base + max_workers overflows u32",
            ));
        }
        let base = ManagerBase {
            shard_manager: config.shard_manager.clone(),
            default_db: config.default_db.clone(),
            default_table: config.default_table.clone(),
            protocol: config.protocol,
            limits: config.limits,
            auth_password: config.auth_password.clone(),
            sql_shared: config.sql_shared.clone(),
            tls_config: config.tls_config.clone(),
            inbox_capacity: config.inbox_capacity.max(64),
        };
        let mut slots = Vec::with_capacity(max_workers);
        for i in 0..max_workers {
            slots.push(WorkerSlot {
                worker_id: base_worker_id + i as u32,
                generation: 0,
                state: WorkerState::Stopped,
                handle: None,
                join: None,
                stats: None,
                reply_bus: None,
            });
        }
        let manager = Arc::new(Self {
            min_workers,
            max_workers,
            scale,
            base,
            inner: Mutex::new(ManagerInner {
                slots,
                scale_ups: 0,
                scale_downs: 0,
                worker_deaths: 0,
                last_scale_at_ms: None,
                scale_up_since_ms: None,
                prev_full_waits: 0,
            }),
            directory: RwLock::new(Vec::new()),
            rr: AtomicUsize::new(0),
            next_conn_id: Arc::new(AtomicU64::new(0)),
            shutdown: AtomicBool::new(false),
            wake: Arc::new(SupervisorWake {
                stop: Mutex::new(false),
                cv: Condvar::new(),
            }),
            supervisor: Mutex::new(None),
        });
        crate::metrics::WORKER_MIN_WORKERS.store(min_workers as u64, Ordering::Relaxed);
        crate::metrics::WORKER_MAX_WORKERS.store(max_workers as u64, Ordering::Relaxed);
        for _ in 0..min_workers {
            match manager.start_worker() {
                Ok(Some(_)) => {}
                Ok(None) => break,
                Err(e) => {
                    manager.shutdown();
                    return Err(e);
                }
            }
        }
        let weak = Arc::downgrade(&manager);
        let wake = manager.wake.clone();
        let sup = thread::Builder::new()
            .name("worker-scaler".to_string())
            .spawn(move || supervisor_loop(weak, wake))
            .map_err(|e| std::io::Error::other(format!("spawn worker-scaler: {e}")))?;
        *manager.supervisor.lock().unwrap_or_else(|e| e.into_inner()) = Some(sup);
        Ok(manager)
    }

    pub(super) fn tick_duration(&self) -> Duration {
        Duration::from_millis(self.scale.tick_ms.max(1))
    }

    pub(super) fn retain_directory(&self, keep: impl Fn(&Arc<WorkerHandle>) -> bool) {
        let mut dir = self.directory.write().unwrap_or_else(|e| e.into_inner());
        dir.retain(keep);
    }

    pub(super) fn snapshot_directory(&self) -> Vec<Arc<WorkerHandle>> {
        self.directory
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    /// 启动一个 worker (受 max_workers/空闲槽位限制).
    pub(super) fn start_worker(&self) -> std::io::Result<Option<u32>> {
        if self.shutdown.load(Ordering::Acquire) {
            return Ok(None);
        }
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if self.shutdown.load(Ordering::Acquire) {
            return Ok(None);
        }
        self.reap_finished_locked(&mut inner);
        let Some(idx) = inner
            .slots
            .iter()
            .position(|s| s.state == WorkerState::Stopped && s.join.is_none())
        else {
            return Ok(None);
        };
        let worker_id = inner.slots[idx].worker_id;
        let generation = inner.slots[idx].generation + 1;
        let (tx, rx) = bounded::<NewConn>(self.base.inbox_capacity.max(64));
        let efd = unsafe { libc::eventfd(0, libc::EFD_CLOEXEC | libc::EFD_NONBLOCK) };
        if efd < 0 {
            return Err(std::io::Error::last_os_error());
        }
        let wakeup = unsafe { OwnedFd::from_raw_fd(efd) };
        let stop = Arc::new(AtomicBool::new(false));
        let stats = Arc::new(WorkerStats::new());
        let reply_bus = self.base.shard_manager.reply_bus_set.get_arc(worker_id);
        let join = spawn_worker_thread(
            worker_id,
            rx,
            efd,
            reply_bus.clone(),
            &self.base,
            stop.clone(),
            stats.clone(),
            self.next_conn_id.clone(),
        )?;
        // 槽位复用: 清掉上一代残余回包并恢复接收.
        reply_bus.activate();
        let handle = Arc::new(WorkerHandle {
            worker_id,
            generation,
            channel: WorkerChannel { sender: tx, wakeup },
            stop,
            stats: stats.clone(),
            reply_bus: reply_bus.clone(),
        });
        let slot = &mut inner.slots[idx];
        slot.state = WorkerState::Active;
        slot.generation = generation;
        slot.handle = Some(handle.clone());
        slot.join = Some(join);
        slot.stats = Some(stats);
        slot.reply_bus = Some(reply_bus);
        {
            let mut dir = self.directory.write().unwrap_or_else(|e| e.into_inner());
            dir.push(handle);
            dir.sort_by_key(|h| h.worker_id);
        }
        crate::metrics::WORKER_COUNT.fetch_add(1, Ordering::Relaxed);
        nlog::info!("worker", "started worker-{worker_id} (gen {generation})");
        Ok(Some(worker_id))
    }

    /// 回收已退出/异常的 worker 槽位 (要求调用方持有 inner 锁).
    pub(super) fn reap_finished_locked(&self, inner: &mut ManagerInner) {
        for slot in inner.slots.iter_mut() {
            let finished = slot.join.as_ref().is_some_and(|j| j.is_finished());
            if !finished {
                continue;
            }
            let was_active = slot.state == WorkerState::Active;
            let was_running = slot.state != WorkerState::Stopped;
            let worker_id = slot.worker_id;
            let generation = slot.generation;
            self.retain_directory(|h| !(h.worker_id == worker_id && h.generation == generation));
            if let Some(join) = slot.join.take() {
                let joined = join.join();
                if joined.is_err() {
                    nlog::error!("worker", "worker-{worker_id} thread panicked");
                }
            }
            if was_active {
                inner.worker_deaths += 1;
                nlog::warn!(
                    "worker",
                    "worker-{worker_id} exited unexpectedly; supervisor will restore min workers"
                );
            }
            if let Some(bus) = slot.reply_bus.take() {
                bus.retire();
            }
            slot.handle = None;
            slot.stats = None;
            slot.state = WorkerState::Stopped;
            if was_running {
                crate::metrics::WORKER_COUNT.fetch_sub(1, Ordering::Relaxed);
            }
        }
    }

    pub(super) fn mark_channel_dead(&self, worker_id: u32, generation: u64) {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(idx) = inner.slots.iter().position(|s| {
            s.worker_id == worker_id && s.generation == generation && s.state == WorkerState::Active
        }) {
            inner.slots[idx].state = WorkerState::Draining;
            self.retain_directory(|h| !(h.worker_id == worker_id && h.generation == generation));
            if let Some(bus) = inner.slots[idx].reply_bus.clone() {
                bus.retire();
            }
            nlog::warn!(
                "worker",
                "worker-{worker_id} channel closed unexpectedly; draining for reap"
            );
        }
    }

    /// 扩容 count 个 worker, 返回实际启动数.
    pub fn scale_up(&self, count: usize) -> std::io::Result<usize> {
        let mut started = 0usize;
        for _ in 0..count {
            match self.start_worker()? {
                Some(_) => started += 1,
                None => break,
            }
        }
        if started > 0 {
            let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            inner.scale_ups += started as u64;
            inner.last_scale_at_ms = Some(now_ms());
            crate::metrics::WORKER_SCALE_UPS.fetch_add(started as u64, Ordering::Relaxed);
            let active = inner
                .slots
                .iter()
                .filter(|s| s.state == WorkerState::Active)
                .count();
            nlog::info!(
                "worker",
                "scaled up {started} worker(s); active={active}/{}",
                self.max_workers
            );
        }
        Ok(started)
    }

    /// 缩容一个空闲 worker (active_conns == 0 且当前 active > min_workers).
    pub fn scale_down_idle(&self) -> bool {
        let now = now_ms();
        self.scale_down_idle_with_min_age(now, 0)
    }

    pub(super) fn scale_down_idle_with_min_age(&self, now: u64, min_idle_ms: u64) -> bool {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if self.shutdown.load(Ordering::Acquire) {
            return false;
        }
        self.reap_finished_locked(&mut inner);
        let active_count = inner
            .slots
            .iter()
            .filter(|s| s.state == WorkerState::Active)
            .count();
        if active_count <= self.min_workers {
            return false;
        }
        let Some(idx) = inner.slots.iter().enumerate().rev().find_map(|(i, slot)| {
            if slot.state != WorkerState::Active {
                return None;
            }
            let stats = slot.stats.as_ref()?;
            if stats.active_conns() != 0 {
                return None;
            }
            if min_idle_ms > 0 && now.saturating_sub(stats.idle_since_ms()) < min_idle_ms {
                return None;
            }
            Some(i)
        }) else {
            return false;
        };
        let worker_id = inner.slots[idx].worker_id;
        let generation = inner.slots[idx].generation;
        inner.slots[idx].state = WorkerState::Draining;
        let handle_opt = inner.slots[idx].handle.clone();
        if let Some(handle) = &handle_opt {
            // 先置 stop 再摘目录, 缩小 acceptor 向正在停止的 worker 投递新连接的窗口.
            handle.stop.store(true, Ordering::Release);
        }
        self.retain_directory(|h| !(h.worker_id == worker_id && h.generation == generation));
        if let Some(handle) = handle_opt {
            handle.channel.notify();
        }
        if let Some(join) = inner.slots[idx].join.take()
            && join.join().is_err()
        {
            nlog::warn!("worker", "worker-{worker_id} panicked during scale down");
        }
        let reply_bus = inner.slots[idx].reply_bus.take();
        if let Some(bus) = reply_bus {
            // worker 已退出: 退休 reply bus, 迟到 shard 回包直接丢弃不再阻塞 shard 线程.
            bus.retire();
        }
        let slot = &mut inner.slots[idx];
        slot.state = WorkerState::Stopped;
        slot.handle = None;
        slot.stats = None;
        inner.scale_downs += 1;
        inner.last_scale_at_ms = Some(now_ms());
        crate::metrics::WORKER_SCALE_DOWNS.fetch_add(1, Ordering::Relaxed);
        crate::metrics::WORKER_COUNT.fetch_sub(1, Ordering::Relaxed);
        let active = inner
            .slots
            .iter()
            .filter(|s| s.state == WorkerState::Active)
            .count();
        nlog::info!(
            "worker",
            "stopped idle worker-{worker_id}; active={active}/{}",
            self.max_workers
        );
        true
    }
}
