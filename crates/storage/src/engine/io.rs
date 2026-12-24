use std::io;

use crate::meta_cache::MetaCache;
use crate::pager::Pager;
use crate::registry::{DbHandle, DbRegistry, RegistryError};
use crate::types::PAGE_SIZE;

use super::types::StorageEngine;

impl StorageEngine {
    /// 写一个 page. 分配新 vpid, 走 nowchunks.
    pub async fn put(&mut self, data: [u8; PAGE_SIZE]) -> io::Result<u64> {
        if self.registry.replay_required {
            return Err(io::Error::other(
                "storage engine must be reopened: a committed write set needs replay or reconciliation",
            ));
        }
        self.pager
            .create(crate::page_pool::PageBuf::from_array(data))
            .await
    }

    /// 读 page 数据. 三源查找.
    pub async fn get(&mut self, vpid: u64) -> io::Result<crate::page_pool::PageBuf> {
        self.pager.read(vpid).await
    }

    /// 显式 flush: nowchunks → .block (pwrite + fsync) → chunk_list → meta flush.
    pub async fn flush(&mut self) -> io::Result<()> {
        self.sync_segment_backends()?;
        self.flush_vector_tables().await?;
        self.registry
            .persist_all_table_dir_roots(&mut self.pager)
            .await
            .map_err(|e| io::Error::other(e.to_string()))?;
        self.pager.flush().await?;
        self.mark_vector_free_extents_durable();
        // ⭐ M3-1b: 统计随 flush 持久化 (重启后保留近似统计)
        self.save_stats();
        Ok(())
    }

    /// 隐式 flush 后 drop. **不**保证 fsync (调用方应先调 flush).
    pub async fn close(mut self) -> io::Result<()> {
        // Make the WAL tail durable before any fallible flush step: if one of
        // them returns early (leaving segments on disk), every record whose
        // effects the pager may have persisted must already be in the WAL.
        self.wal_barrier().await?;
        // ⭐ 退出完整性 (2026-07-26): 顺序必须是 **先 flush 后 drive**.
        // flush 写 nowchunks 最新视图并清除同 key 的 stale pending (防回滚);
        // drive_write_queue 再写剩余 pending (nowchunks 中无新版本的 chunk).
        // 两步内部都保证 "chunk data 全部写完才刷 meta".
        self.sync_segment_backends()?;
        self.flush_vector_tables().await?;
        self.registry
            .persist_all_table_dir_roots(&mut self.pager)
            .await
            .map_err(|e| io::Error::other(e.to_string()))?;
        self.pager.flush().await?;
        self.pager.drive_write_queue().await?;
        // ⭐ M3-1b: 统计落盘 (close 直调 pager.flush 绕过 engine.flush, 需显式 save)
        self.save_stats();
        // ⭐ WAL (F60): 正常关闭 = 全量已落盘, 全部段可删 (重启免重放).
        // 删除失败必须向上传播, 避免残留旧段在下次启动被重放.
        //
        // 例外: 目录写回失败 / 事务发布失败时, 只有 WAL 能补齐已提交的记录.
        // 删段会把可见状态永久固化成"只有前缀". 此时先把 WAL 刷盘 (Periodic
        // 档可能仍有未 fsync 的记录, 丢它们会让重放复活旧值), 再保留段交给
        // 下次 open() 重放.
        if self.registry.replay_required {
            self.wal.take();
        } else if let Some(w) = self.wal.take() {
            w.purge_all()?;
        }
        Ok(())
    }

    /// 暴露 meta cache (高级用法: 调试, 直接读写映射).
    pub fn meta(&mut self) -> &mut MetaCache {
        self.pager.meta()
    }

    // =================================================================
    // ⭐ WAL (F60): shard 主循环接线面
    // =================================================================

    /// 当前 WAL 档位 (Off = 未启用).
    pub fn wal_mode(&self) -> crate::wal::WalMode {
        self.wal
            .as_ref()
            .map_or(crate::wal::WalMode::Off, |w| w.mode())
    }

    /// 有未持久化的 WAL 内容 (strict 档回复前判断是否需 barrier).
    pub fn wal_needs_sync(&self) -> bool {
        self.wal.as_ref().is_some_and(|w| w.needs_sync())
    }

    /// WAL 持久化屏障: buf 落盘 + fsync (strict 档回复前 / 显式 flush 前).
    pub async fn wal_barrier(&mut self) -> io::Result<()> {
        match self.wal.as_mut() {
            Some(w) => w.flush_and_sync().await,
            None => Ok(()),
        }
    }

    /// Periodic 档心跳: 距上次 sync ≥ 1s 且有内容 → 落盘+fsync.
    pub async fn wal_periodic_tick(&mut self) -> io::Result<()> {
        const WAL_SYNC_PERIOD: std::time::Duration = std::time::Duration::from_secs(1);
        match self.wal.as_mut() {
            Some(w)
                if w.mode() == crate::wal::WalMode::Periodic && w.periodic_due(WAL_SYNC_PERIOD) =>
            {
                w.flush_and_sync().await
            }
            _ => Ok(()),
        }
    }

    /// 刷盘快照触发时调用 (同轮内无并发写): seal 当前段.
    /// 失败时返回错误且不切换/不删除任何段; 调用方不得视为 seal 成功.
    pub fn wal_seal(&mut self) -> io::Result<()> {
        match self.wal.as_mut() {
            Some(w) => w.seal(),
            None => Ok(()),
        }
    }

    /// meta 全部持久化后调用: 删除 sealed 段 (其记录已由 chunk+meta 覆盖).
    ///
    /// ⭐ P0: 还必须无 nowchunks 驻留页 — meta 持久 ≠ 数据页持久; 若页面仅
    /// 在 RAM, 删段后 crash 会丢已确认写. 驻留页由 128MB 上限触发的全量
    /// flush 清理 (见 shard 主循环).
    pub fn wal_drop_sealed_if_meta_flushed(&mut self) -> io::Result<()> {
        if self.pager.meta_all_flushed()
            && !self.pager.has_dirty_nowchunks()
            && self.segments_clean()
            && self.vector_tables_checkpointed()
            && !self.registry.replay_required
        {
            self.mark_vector_free_extents_durable();
            if let Some(w) = self.wal.as_mut() {
                w.drop_sealed()?;
            }
        }
        Ok(())
    }

    /// True when a committed record set still awaits WAL replay. Callers must
    /// keep the WAL and stop mutating; only a reopen can reconcile.
    pub fn replay_required(&self) -> bool {
        self.registry.replay_required
    }

    /// Reject mutations while a committed record set awaits replay: the live
    /// state may already be ahead of the durable image, and accepting more
    /// writes would make replay rebuild a different history.
    pub(crate) fn ensure_writable(&self) -> Result<(), RegistryError> {
        if self.registry.replay_required {
            return Err(RegistryError::ReplayRequired);
        }
        Ok(())
    }

    /// sealed WAL 段总字节数 (保留上限判据).
    pub fn wal_sealed_bytes(&self) -> u64 {
        self.wal.as_ref().map_or(0, |w| w.sealed_bytes())
    }

    /// Durable checkpoint LSN watermark (0 when no checkpoint has persisted).
    pub fn wal_checkpoint_lsn(&self) -> u64 {
        self.wal.as_ref().map_or(0, |w| w.checkpoint_lsn())
    }

    /// Cumulative WAL counters (zero when WAL is disabled).
    pub fn wal_stats(&self) -> crate::wal::WalStats {
        self.wal
            .as_ref()
            .map_or_else(crate::wal::WalStats::default, |w| w.stats())
    }

    /// chunk_list 缓存大小 (测试 helper).
    pub fn chunk_cache_len(&mut self) -> usize {
        self.pager.chunk_cache_len()
    }

    /// 暴露内部 Pager (T10/T11 catalog 集成: 用于构造 TableDirectory / DbRegistry).
    ///
    /// **生命周期**: 返回的 `&mut Pager` 与 engine 内部 pager 同一生命周期.
    /// 调用方不能在持此借用期间调 `engine.put/get/flush/close` (会双重 &mut).
    pub fn pager_mut(&mut self) -> &mut Pager {
        &mut self.pager
    }

    /// **辅助**: 同时拿 `&mut Pager` 和 `&mut DbRegistry`, 解决 caller 既要操作
    /// pager 又要拿 DbHandle 的 split borrow 问题.
    ///
    /// **为什么需要**: `&mut self` 借整个 engine, `pager_mut()` 和 `registry_mut()`
    /// 不能同时存在. 此方法用 destructure 借分开字段, 绕过 borrow checker.
    pub fn split_pager_and_registry(&mut self) -> (&mut Pager, &mut DbRegistry) {
        (&mut self.pager, &mut self.registry)
    }

    /// **辅助**: 同时拿 `&mut Pager` 和 `&mut DbHandle<db>`, 解决 split borrow.
    /// db 不存在返回 `RegistryError::DbNotFound`.
    pub fn pager_and_db(
        &mut self,
        db_name: &str,
    ) -> Result<(&mut Pager, &mut DbHandle), RegistryError> {
        let (pager, registry) = self.split_pager_and_registry();
        let db_handle = registry.open_db(db_name)?;
        Ok((pager, db_handle))
    }
}
