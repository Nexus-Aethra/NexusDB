// ShardManager impl 子模块：lifecycle.
use super::*;

impl ShardManager {
    /// 关闭所有 shard 线程, 干净退出.
    /// ⭐ 优雅关闭 (经 `&self`, **不要求 Arc 独占**) — 审计新 P1-18.
    ///
    /// 旧退出路径 (main.rs) 用 `Arc::try_unwrap(mgr)` 拿独占引用再调
    /// `close(self)`; 但 `sql_shared.cluster_ctl` 等处持有 Arc 克隆,
    /// try_unwrap 必失败 → close 被跳过 → shard 线程被进程退出硬杀,
    /// nowchunks 里的 dirty data **每次关机都丢** (最近写入窗口).
    ///
    /// 本方法两步: ① flush 全部 shard (dirty data 落盘, durability 关键);
    /// ② 发 Shutdown 等各 shard 确认退出. 幂等 (重复调用直接返回).
    pub fn shutdown(&self) -> ShardResult<()> {
        if self
            .shutdown_started
            .swap(true, std::sync::atomic::Ordering::AcqRel)
        {
            return Ok(());
        }
        // 1. flush: 把各 shard nowchunks 的 dirty data 落盘
        for shard in &self.shards {
            let (tx, fut) = PendingReply::new();
            shard.inbox.push_spin(ShardRequest::Flush { reply: tx });
            if block_on_v2(fut).is_err() {
                return Err(ShardError::ChannelClosed);
            }
        }
        // 2. Shutdown: 等各 shard 确认 (它们随后自行退出循环)
        for shard in &self.shards {
            let (tx, fut) = PendingReply::new();
            // 忽略 send 错误 (shard 可能已死)
            shard.inbox.push_spin(ShardRequest::Shutdown { reply: tx });
            // 等 reply (block_on_v2 已有超时, 不会死锁)
            let _ = block_on_v2(fut);
        }
        Ok(())
    }

    pub fn close(mut self) -> ShardResult<()> {
        // 1. 停机握手 (flush + Shutdown; 若调用方已 shutdown 过则为幂等 no-op)
        self.shutdown()?;

        // 2. drop senders (让 mpsc 关闭, shard loop 也会 break)
        drop(std::mem::take(&mut self.shards));

        // 3. join 所有线程
        for (i, join) in std::mem::take(&mut self.threads).into_iter().enumerate() {
            join.join().map_err(|_| ShardError::JoinPanic(i))?;
        }
        Ok(())
    }

    /// ⭐ Flush all shards: 把所有 shard 的 nowchunks dirty data 落盘到磁盘并插入 chunk_list.
    ///
    /// 调用后所有数据 durability = disk + chunk_list 命中, 不依赖 nowchunks.
    ///
    /// **用法**: 长时间 batch 写后, 想 verify 数据一致性时调用一次.
    pub fn flush_all(&self) -> ShardResult<()> {
        for shard in &self.shards {
            let (tx, fut) = PendingReply::new();
            shard.inbox.push_spin(ShardRequest::Flush { reply: tx });
            if block_on_v2(fut).is_err() {
                return Err(ShardError::ChannelClosed);
            }
        }
        Ok(())
    }
}

impl Drop for ShardManager {
    /// RAII 兜底: 忘记显式 `close()`/`shutdown()` 时 (典型: 测试只 `drop(mgr)`,
    /// 或 panic unwind), 在此停 shard 线程并 join.
    ///
    /// 没有这层兜底时, 泄漏的 shard 线程会带着引擎无限空转 (idle 循环 10ms
    /// poll 唤醒驱动持久化检查), 直到进程退出 — 测试套件里每个未 close 的
    /// manager 泄漏 num_shards 个持续耗 CPU 的线程.
    ///
    /// 与显式路径幂等兼容: `close()` 已 take 空字段 + `shutdown()` 有
    /// `shutdown_started` 标志, 本实现随后为 no-op.
    fn drop(&mut self) {
        // flush + Shutdown (尽力而为: 失败也继续停线程, 不让泄漏线程空转)
        let _ = self.shutdown();
        drop(std::mem::take(&mut self.shards));
        for join in std::mem::take(&mut self.threads) {
            let _ = join.join();
        }
    }
}
