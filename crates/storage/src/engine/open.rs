use std::path::PathBuf;

use crate::chunk_lru::ChunkList;
use crate::chunk_writer::{ChunkWriter, NowChunks};
use crate::engine_io::init_meta_page;
use crate::meta_page::META_VPID;
use crate::pager::Pager;
use crate::pager_io::PagerIo;
use crate::recover::{recover, recover_for_shard, shard_dir_path};
use crate::registry::DbRegistry;
use crate::table_directory::TABLE_DEFAULT_PAGE_SIZE;
use crate::types::{DEFAULT_DB_ID, DEFAULT_DB_NAME, DEFAULT_SHARD_ID, IoBackend};

use super::types::{OpenOptions, StorageEngine, StorageError};

impl StorageEngine {
    /// 打开或创建存储引擎.
    ///
    /// 流程 (DESIGN §4.5 + §3.0.3):
    /// 1. 若 `create_if_missing` = true, 创建 `block_dir` + `page.mate` + 第一个 `.block` 文件
    /// 2. 调 `recover(block_dir)` 扫描已有 .block 重建 MetaCache + Allocator 状态
    /// 3. 创建 `ChunkWriter` (持有 .block fd) + `ChunkList` (LRU 缓存) + `NowChunks` (写缓冲)
    /// 4. 拼装 `Pager`
    pub async fn open(opts: OpenOptions) -> Result<Self, StorageError> {
        if opts.chunk_cache_size == 0 {
            return Err(StorageError::InvalidOptions(
                "chunk_cache_size must be > 0".to_string(),
            ));
        }

        // ⭐ T12.12 路径解析: 优先显式 block_dir, 否则 block_root + db_name + shard_id
        // ⭐ T12.17: db_name 从 opts.db_name 取 (None → DEFAULT_DB_NAME)
        let direct_block_dir: Option<PathBuf> = opts.block_dir.clone();
        let opts_db_name: String = opts
            .db_name
            .clone()
            .unwrap_or_else(|| DEFAULT_DB_NAME.to_string());
        let (block_root, db_name, shard_id, block_dir_for_io) = if let Some(bd) = direct_block_dir {
            // 直达目录模式: block_dir 直接是 .block 所在
            // opts.db_name 在直达目录模式下被忽略 (路径不拼接)
            (
                bd.clone(),
                DEFAULT_DB_NAME.to_string(),
                DEFAULT_SHARD_ID,
                bd,
            )
        } else {
            // ⭐ T12.17 修复: tuple 第二项必须用 opts_db_name, 而不是 DEFAULT_DB_NAME,
            // 否则 recover_for_shard 扫描错误目录 (路径已经用了 db_name, 但 recover 不知情)
            let shard_dir = shard_dir_path(&opts.block_root, &opts_db_name, opts.shard_id);
            (
                opts.block_root.clone(),
                opts_db_name,
                opts.shard_id,
                shard_dir,
            )
        };

        // 1. 创建目录和占位文件
        if opts.create_if_missing {
            std::fs::create_dir_all(&block_dir_for_io)?;
            let mate = block_dir_for_io.join("page.mate");
            if !mate.exists() {
                let f = std::fs::File::create(&mate)?;
                // MetaCache 需要 10MB mate; 预分配避免后续 read 短
                f.set_len(10 * 1024 * 1024)?;
            }
            // 创建第一个 .block 文件 (file_id 0 → "000001.block")
            let first_block = block_dir_for_io.join("000001.block");
            if !first_block.exists() {
                let f = std::fs::File::create(&first_block)?;
                f.set_len(10 * 1024 * 1024)?;
            }
        }

        // 2. recover (直达目录 / shard 目录模式)
        let mut recovered = if opts.block_dir.is_some() {
            recover(&block_dir_for_io)?
        } else {
            recover_for_shard(&block_root, &db_name, shard_id)?
        };

        // ⭐ P3: 记录 init 前 mate 是否已有 MetaPage — 只有可信 checkpoint
        // 才允许重启 free-list 回收 (mate 丢失时扫描无法识别 internal 页,
        // 回收未知 chunk 可能销毁仅存副本).
        let mate_had_meta = recovered.meta.read(META_VPID).is_some();

        // 2.5 ⭐ 初始化 MetaPage (T9 集成):
        //     - 如果 vpid 0 未在 MetaCache 中 (全新库), 写空 MetaPage 到 chunk 0 page 0,
        //       并在 MetaCache 中记录 vpid 0 → META_PID
        //     - 调整 vpid_alloc / pid_alloc, 使 vpid 0 / page 0 永远保留给 MetaPage
        if !mate_had_meta {
            init_meta_page(&block_dir_for_io, &mut recovered.meta)?;
        }
        // 只确保默认 16 KiB 流跳过 MetaPage 的 page 0；不能重建整个
        // allocator，否则会丢掉 recover 已恢复的 4/8/32 KiB stream。
        recovered.pid_alloc.ensure_meta_page_reserved();
        // 不论 meta 中是否已有 vpid 0, vpid_alloc 都至少从 1 开始
        if recovered.vpid_alloc.current() < 1 {
            // vpid_alloc 内部 next_vpid 直接跳到 1 (覆盖 vpid 0)
            // 用 VpidAllocator::new(initial) 重建
            recovered.vpid_alloc = crate::alloc::VpidAllocator::new(1);
        }

        // 3. 创建 ChunkWriter (持有 .block fd)
        // 注意: ChunkWriter::new 会重新 open .block, 我们的预创建 set_len 会被保留
        // Pager 实际写 .block 时, 走 key.file_id + 1 命名
        // recover 推断 last_file_id 后, 新写入从 next_file_id 开始
        // 简化: 我们总是用 next_file_id 推断的 block_path
        // ⭐ M3-1b: 统计持久化路径 (block_dir/stats.bin; 须在 pager move block_dir_for_io 前算好)
        let stats_path = block_dir_for_io.join("stats.bin");
        let active_file_id = recovered.pid_alloc.max_chunk().0;
        let block_path = block_dir_for_io.join(format!("{:06}.block", active_file_id + 1));
        // 如果推断的 block 不存在 (e.g., new db), 用第一个
        let block_path = if block_path.exists() {
            block_path
        } else {
            block_dir_for_io.join("000001.block")
        };
        let writer = ChunkWriter::new(&block_path)?;

        // T17+T18a: 创建 IO 后端 (PagerIo), 携带 io_config
        let pager_io = PagerIo::new(opts.io_config);

        // 4. 拼装 Pager
        let pager = if opts.block_dir.is_some() {
            Pager::with_io(
                block_dir_for_io,
                recovered.meta,
                recovered.vpid_alloc,
                recovered.pid_alloc,
                ChunkList::new(opts.chunk_cache_size),
                NowChunks::new(),
                writer,
                pager_io,
            )
        } else {
            Pager::new_for_shard_with_io(
                block_root.clone(),
                db_name,
                shard_id,
                recovered.meta,
                recovered.vpid_alloc,
                recovered.pid_alloc,
                ChunkList::new(opts.chunk_cache_size),
                NowChunks::new(),
                writer,
                pager_io,
            )
        };

        // 5. ⭐ 加载 DbRegistry
        let mut pager_for_registry = pager;
        // ⭐ G1: 从全量平坦 meta 反推重建 chunk/block 活性统计 (GC 基础)
        pager_for_registry.rebuild_liveness_with_restart_free(mate_had_meta);
        let registry = DbRegistry::load(&mut pager_for_registry)
            .await
            .map_err(|e| {
                StorageError::Io(std::io::Error::other(format!("DbRegistry::load: {}", e)))
            })?;

        let extent_allocator = crate::extent::ExtentAllocator::open(&pager_for_registry.block_dir)
            .map_err(StorageError::Io)?;
        let mut engine = Self {
            pager: pager_for_registry,
            registry,
            current_db: DEFAULT_DB_ID,
            composite_tables: std::collections::HashMap::new(),
            schemas: std::collections::HashMap::new(),
            index_blooms: std::collections::HashMap::new(),
            bloom_skip_count: 0,
            wal: None, // 重放期间保持 None (append 自动跳过)
            segment_backends: std::collections::HashMap::new(),
            next_txn_id: std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_nanos() as u64)
                .unwrap_or(1)
                .max(1),
            default_page_size: TABLE_DEFAULT_PAGE_SIZE,
            segment_tombstone_counts: std::collections::HashMap::new(),
            last_segment_maint: std::time::Instant::now(),
            row_counts: std::collections::HashMap::new(),
            distinct_counts: std::collections::HashMap::new(),
            range_counts: std::collections::HashMap::new(),
            stats_path,
            put_trace_enabled: std::env::var("NLOG_PROBE").is_ok_and(|value| value == "1"),
            last_put_trace: None,
            commit_epoch: crate::snapshot::CommitEpoch::ZERO,
            vector_tables: std::collections::HashMap::new(),
            extent_allocator,
            txn_replay_required: false,
        };
        // ⭐ M3-1b: 加载持久化统计 (缺失/损坏 → 空统计, 无碍)
        engine.load_stats();
        // ⭐ U3: 从 data 行重建复合结构计数 (修复 crash 中 meta count 漂移).
        engine.rebuild_composite_counts().await.map_err(|e| {
            StorageError::Io(std::io::Error::other(format!(
                "rebuild_composite_counts: {e}"
            )))
        })?;
        // ⭐ WAL (F60): 重放现存段 (填补上次 crash 的刷盘窗口), 完成后删段并
        // 启用新 WalWriter. 即使本次以 Off 打开, 也要吸收并清理上一次运行残留的
        // WAL 段, 否则之后切回 Strict/Periodic 会重放陈旧记录.
        let wal_dir = if let Some(bd) = &opts.block_dir {
            bd.clone()
        } else {
            block_root.clone()
        };
        let segs = crate::wal::WalWriter::existing_segments(&wal_dir, shard_id)
            .map_err(StorageError::Io)?;
        if !segs.is_empty() {
            let checkpoint_lsn =
                crate::wal::load_checkpoint_lsn(&wal_dir, shard_id).map_err(StorageError::Io)?;
            let replay_result = engine
                .replay_wal_segments(&segs, shard_id, checkpoint_lsn)
                .await;
            // 无论重放是否完整, 已成功的产物先落盘, 保证重试幂等。
            engine.flush_vector_tables().await?;
            engine.pager.flush().await?;
            engine.mark_vector_free_extents_durable();
            engine.sync_segment_backends()?;
            let summary = replay_result?;
            // Replayed state is now durable: advance the checkpoint watermark
            // before removing replayed segments so LSNs and prefix reclamation
            // restart above everything already covered.
            if summary.max_lsn > 0 {
                crate::wal::persist_checkpoint_lsn(&wal_dir, shard_id, summary.max_lsn)
                    .map_err(StorageError::Io)?;
            }
            crate::wal::WalWriter::purge_replayed(&segs).map_err(StorageError::Io)?;
        }
        if opts.wal_mode != crate::wal::WalMode::Off {
            engine.wal = Some(
                crate::wal::WalWriter::open(
                    &wal_dir,
                    shard_id,
                    opts.wal_mode,
                    matches!(opts.io_backend, IoBackend::IoUring),
                )
                .map_err(StorageError::Io)?,
            );
        }
        Ok(engine)
    }
}
