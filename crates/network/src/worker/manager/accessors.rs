// WorkerManager 访问器、指标、维护与关闭方法。
use super::*;

impl WorkerManager {
    /// 配置的最大 worker 槽位数.
    pub fn max_workers(&self) -> usize {
        self.max_workers
    }

    /// 配置的最小 worker 数.
    pub fn min_workers(&self) -> usize {
        self.min_workers
    }

    /// 新连接是否使用 least-loaded 自适应分发.
    pub fn adaptive_lb(&self) -> bool {
        self.scale.adaptive_lb
    }

    /// 当前 active worker 数量.
    pub fn worker_count(&self) -> usize {
        self.directory
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .len()
    }

    pub fn is_shutting_down(&self) -> bool {
        self.shutdown.load(Ordering::Acquire)
    }

    /// 向目录中的 active worker 分发新连接. 失败时内部 drop NewConn 关闭 fd.
    pub(crate) fn deliver_new_conn(
        &self,
        lb: LbStrategy,
        peer: SocketAddr,
        new_conn: NewConn,
        stop: &AtomicBool,
    ) -> Result<(), ()> {
        let mut pending = Some(new_conn);
        let mut attempts = 0u32;
        loop {
            if stop.load(Ordering::Acquire) || self.is_shutting_down() {
                drop(pending.take());
                return Err(());
            }
            let handles = self.snapshot_directory();
            if handles.is_empty() {
                attempts += 1;
                if attempts >= 100 {
                    drop(pending.take());
                    return Err(());
                }
                thread::sleep(Duration::from_millis(1));
                continue;
            }
            let n = handles.len();
            let start = self.rr.fetch_add(1, Ordering::Relaxed) % n;
            let start = match lb {
                LbStrategy::RoundRobin | LbStrategy::LeastLoaded => start,
                LbStrategy::Random => {
                    let mut h = DefaultHasher::new();
                    peer.hash(&mut h);
                    (h.finish() as usize) % n
                }
                LbStrategy::Sticky => {
                    let mut h = DefaultHasher::new();
                    peer.ip().hash(&mut h);
                    (h.finish() as usize) % n
                }
            };
            let mut order: Vec<usize> = (0..n).collect();
            if lb == LbStrategy::LeastLoaded {
                order.sort_by_key(|&i| (handles[i].stats.active_conns(), (i + n - start) % n));
            } else {
                order.rotate_left(start);
            }
            let mut conn = pending.take().expect("pending new conn");
            for i in order {
                let handle = &handles[i];
                if handle.stop.load(Ordering::Acquire) {
                    continue;
                }
                match handle.channel.sender.try_send(conn) {
                    Ok(()) => {
                        handle.channel.notify();
                        return Ok(());
                    }
                    Err(TrySendError::Full(c)) => {
                        conn = c;
                    }
                    Err(TrySendError::Disconnected(c)) => {
                        conn = c;
                        self.mark_channel_dead(handle.worker_id, handle.generation);
                    }
                }
            }
            pending = Some(conn);
            attempts += 1;
            if attempts >= 100 {
                drop(pending.take());
                return Err(());
            }
            thread::sleep(Duration::from_millis(1));
        }
    }

    /// 指标快照.
    pub fn metrics(&self) -> WorkerManagerMetrics {
        let now = now_ms();
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let mut workers = Vec::new();
        let scale_ups = inner.scale_ups;
        let scale_downs = inner.scale_downs;
        let worker_deaths = inner.worker_deaths;
        for slot in &inner.slots {
            if !matches!(slot.state, WorkerState::Active | WorkerState::Draining) {
                continue;
            }
            let (Some(stats), Some(handle)) = (&slot.stats, &slot.handle) else {
                continue;
            };
            let active = stats.active_conns();
            let idle_ms = if active == 0 {
                now.saturating_sub(stats.idle_since_ms())
            } else {
                0
            };
            workers.push(WorkerSnapshot {
                worker_id: slot.worker_id,
                state: slot.state,
                generation: slot.generation,
                active_conns: active,
                accepted_total: stats.accepted_total(),
                closed_total: stats.closed_total(),
                pending_replies: handle.reply_bus.len(),
                reply_full_waits: handle.reply_bus.full_waits(),
                idle_ms,
            });
        }
        let active_workers = workers
            .iter()
            .filter(|w| w.state == WorkerState::Active)
            .count();
        let draining_workers = workers
            .iter()
            .filter(|w| w.state == WorkerState::Draining)
            .count();
        let total_conns = workers.iter().map(|w| w.active_conns).sum();
        let total_accepted = workers.iter().map(|w| w.accepted_total).sum();
        let total_closed = workers.iter().map(|w| w.closed_total).sum();
        let pending_replies = workers.iter().map(|w| w.pending_replies).sum();
        let reply_full_waits = workers.iter().map(|w| w.reply_full_waits).sum();
        WorkerManagerMetrics {
            auto: self.scale.auto,
            min_workers: self.min_workers,
            max_workers: self.max_workers,
            active_workers,
            draining_workers,
            total_conns,
            total_accepted,
            total_closed,
            pending_replies,
            reply_full_waits,
            scale_ups,
            scale_downs,
            worker_deaths,
            last_scale_ms: inner.last_scale_at_ms,
            workers,
        }
    }

    pub(super) fn maintenance_tick(&self) {
        if self.shutdown.load(Ordering::Acquire) {
            return;
        }
        loop {
            if self.shutdown.load(Ordering::Acquire) {
                break;
            }
            let active = {
                let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
                self.reap_finished_locked(&mut inner);
                inner
                    .slots
                    .iter()
                    .filter(|s| s.state == WorkerState::Active)
                    .count()
            };
            if active >= self.min_workers {
                break;
            }
            match self.start_worker() {
                Ok(Some(_)) => {}
                Ok(None) => break,
                Err(e) => {
                    nlog::error!("worker", "restore min workers failed: {e}");
                    break;
                }
            }
        }
        if self.scale.auto && !self.shutdown.load(Ordering::Acquire) {
            self.auto_scale_tick();
        }
    }

    pub(super) fn auto_scale_tick(&self) {
        let now = now_ms();
        let handles = self.snapshot_directory();
        let active_count = handles.len();
        if active_count == 0 {
            return;
        }
        let mut total_conns = 0usize;
        let mut pending = 0usize;
        let mut full_waits = 0u64;
        for h in &handles {
            total_conns += h.stats.active_conns();
            pending += h.reply_bus.len();
            full_waits += h.reply_bus.full_waits();
        }
        let avg_high = total_conns >= self.scale.high_watermark.saturating_mul(active_count);
        let pending_high = self.scale.pending_high_watermark > 0
            && pending
                >= self
                    .scale
                    .pending_high_watermark
                    .saturating_mul(active_count);
        let (full_wait_delta, cooldown_ok) = {
            let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            let delta = full_waits.saturating_sub(inner.prev_full_waits);
            inner.prev_full_waits = full_waits;
            let cooldown_ok = inner
                .last_scale_at_ms
                .is_none_or(|t| now.saturating_sub(t) >= self.scale.cooldown_ms);
            (delta, cooldown_ok)
        };
        let high = avg_high || pending_high || full_wait_delta > 0;
        let mut do_up = false;
        {
            let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            if high && active_count < self.max_workers {
                let since = *inner.scale_up_since_ms.get_or_insert(now);
                if now.saturating_sub(since) >= self.scale.scale_up_window_ms && cooldown_ok {
                    inner.scale_up_since_ms = None;
                    do_up = true;
                }
            } else {
                inner.scale_up_since_ms = None;
            }
        }
        if do_up {
            match self.scale_up(1) {
                Ok(n) if n > 0 => return,
                Ok(_) => {}
                Err(e) => nlog::error!("worker", "auto scale up failed: {e}"),
            }
        }
        let low = total_conns <= self.scale.low_watermark.saturating_mul(active_count);
        if cooldown_ok
            && active_count > self.min_workers
            && low
            && self.scale_down_idle_with_min_age(now, self.scale.scale_down_idle_ms)
        {
            nlog::info!("worker", "auto scaled down idle worker");
        }
    }

    /// 停止所有 worker 并 join (幂等).
    pub fn shutdown(&self) {
        self.shutdown.store(true, Ordering::Release);
        {
            let mut stop = self.wake.stop.lock().unwrap_or_else(|e| e.into_inner());
            *stop = true;
            self.wake.cv.notify_all();
        }
        if let Some(sup) = self
            .supervisor
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
        {
            let _ = sup.join();
        }
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        for slot in inner.slots.iter() {
            if let Some(handle) = &slot.handle {
                handle.stop.store(true, Ordering::Release);
            }
        }
        self.directory
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .clear();
        for slot in inner.slots.iter() {
            if let Some(handle) = &slot.handle {
                handle.channel.notify();
            }
        }
        for slot in inner.slots.iter_mut() {
            if let Some(join) = slot.join.take() {
                let _ = join.join();
            }
            if let Some(bus) = slot.reply_bus.take() {
                bus.retire();
            }
            let was_running = slot.state != WorkerState::Stopped;
            slot.state = WorkerState::Stopped;
            slot.handle = None;
            slot.stats = None;
            if was_running {
                crate::metrics::WORKER_COUNT.fetch_sub(1, Ordering::Relaxed);
            }
        }
    }
}
