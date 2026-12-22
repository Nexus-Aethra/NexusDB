use std::io::{self, Write};
use std::path::{Path, PathBuf};

use super::record::{
    OP_DEL_V2, OP_PUT_V2, OP_TXN_COMMIT, OP_VECTOR_DEL, OP_VECTOR_PUT, encode_record_v2,
};
use super::types::WalMode;

/// per-shard WAL 写入器 (Off 档不构造).
pub struct WalWriter {
    dir: PathBuf,
    shard_id: u32,
    mode: WalMode,
    /// 当前段文件 (总是存在).
    cur: std::fs::File,
    cur_seq: u64,
    /// 待 append 的记录 buf (flush 时 write_all 进 cur).
    buf: Vec<u8>,
    /// 自上次 fsync 后有过写盘 (buf 之外还需 fsync 的量).
    dirty_since_sync: bool,
    /// 已 seal 待删段 (对应刷盘在途快照; meta flush 完成后删除).
    sealed: Vec<PathBuf>,
    /// io_uring 后端时 fsync 走异步 SQE (不阻塞 shard 线程).
    use_uring: bool,
    last_sync: std::time::Instant,
}

impl WalWriter {
    fn seg_path(dir: &Path, shard_id: u32, seq: u64) -> PathBuf {
        dir.join(format!("shard_{shard_id}.wal.{seq:06}"))
    }

    /// 列出现存段 (升序) — 重放顺序.
    pub fn existing_segments(dir: &Path, shard_id: u32) -> Vec<PathBuf> {
        let prefix = format!("shard_{shard_id}.wal.");
        let mut segs: Vec<(u64, PathBuf)> = std::fs::read_dir(dir)
            .into_iter()
            .flatten()
            .flatten()
            .filter_map(|e| {
                let name = e.file_name().into_string().ok()?;
                let seq: u64 = name.strip_prefix(&prefix)?.parse().ok()?;
                Some((seq, e.path()))
            })
            .collect();
        segs.sort();
        segs.into_iter().map(|(_, p)| p).collect()
    }

    /// 打开 (不重放 — 重放由 engine 层读 `existing_segments` 后调
    /// `purge_replayed`); 新 cur 段号 = 现存最大 + 1.
    pub fn open(dir: &Path, shard_id: u32, mode: WalMode, use_uring: bool) -> io::Result<Self> {
        std::fs::create_dir_all(dir)?;
        let next_seq = Self::existing_segments(dir, shard_id)
            .last()
            .and_then(|p| p.extension()?.to_str()?.parse::<u64>().ok())
            .map_or(1, |s| s + 1);
        let cur = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(Self::seg_path(dir, shard_id, next_seq))?;
        Ok(Self {
            dir: dir.to_path_buf(),
            shard_id,
            mode,
            cur,
            cur_seq: next_seq,
            buf: Vec::with_capacity(64 * 1024),
            dirty_since_sync: false,
            sealed: Vec::new(),
            use_uring,
            last_sync: std::time::Instant::now(),
        })
    }

    pub fn mode(&self) -> WalMode {
        self.mode
    }

    /// WAL v2 put: carries segment data_id / txn_id / seq for idempotent replay.
    #[allow(clippy::too_many_arguments)]
    pub fn append_put_v2(
        &mut self,
        db: &str,
        table: &str,
        pkey: &[u8],
        value: &[u8],
        data_id: u64,
        txn_id: u64,
        seq: u64,
    ) -> io::Result<()> {
        encode_record_v2(
            &mut self.buf,
            OP_PUT_V2,
            db,
            table,
            pkey,
            Some(value),
            data_id,
            txn_id,
            seq,
        )
    }

    /// WAL v2 delete: carries data_id / txn_id / seq.
    pub fn append_del_v2(
        &mut self,
        db: &str,
        table: &str,
        pkey: &[u8],
        data_id: u64,
        txn_id: u64,
        seq: u64,
    ) -> io::Result<()> {
        encode_record_v2(
            &mut self.buf,
            OP_DEL_V2,
            db,
            table,
            pkey,
            None,
            data_id,
            txn_id,
            seq,
        )
    }

    /// WAL v2 vector-directory put. The value is a fixed 16B VectorRef.
    #[allow(clippy::too_many_arguments)]
    pub fn append_vector_put(
        &mut self,
        db: &str,
        table: &str,
        pkey: &[u8],
        value: &[u8],
        vector_id: u64,
        new_root: Option<u64>,
        seq: u64,
    ) -> io::Result<()> {
        encode_record_v2(
            &mut self.buf,
            OP_VECTOR_PUT,
            db,
            table,
            pkey,
            Some(value),
            vector_id,
            new_root.unwrap_or(0),
            seq,
        )
    }

    /// WAL v2 vector-directory delete.
    pub fn append_vector_del(
        &mut self,
        db: &str,
        table: &str,
        pkey: &[u8],
        vector_id: u64,
        generation: u64,
        seq: u64,
    ) -> io::Result<()> {
        encode_record_v2(
            &mut self.buf,
            OP_VECTOR_DEL,
            db,
            table,
            pkey,
            None,
            vector_id,
            generation,
            seq,
        )
    }

    /// WAL v2 transaction commit decision: recovery only applies records
    /// tagged with `txn_id` when this record is present and durable.
    pub fn append_txn_commit(
        &mut self,
        db: &str,
        table: &str,
        txn_id: u64,
        seq: u64,
    ) -> io::Result<()> {
        encode_record_v2(
            &mut self.buf,
            OP_TXN_COMMIT,
            db,
            table,
            &[],
            None,
            0,
            txn_id,
            seq,
        )
    }

    /// 有未持久化内容 (buf 或已写未 sync).
    pub fn needs_sync(&self) -> bool {
        !self.buf.is_empty() || self.dirty_since_sync
    }

    /// Periodic 档: 距上次 sync 是否已达周期.
    pub fn periodic_due(&self, period: std::time::Duration) -> bool {
        self.needs_sync() && self.last_sync.elapsed() >= period
    }

    /// buf 落盘 + fsync (strict 回复前 / periodic 每秒 / seal 前).
    /// io_uring 后端 fsync 为异步 SQE (协程挂起不阻塞 shard 线程).
    pub async fn flush_and_sync(&mut self) -> io::Result<()> {
        if !self.buf.is_empty() {
            self.cur.write_all(&self.buf)?;
            self.buf.clear();
            self.dirty_since_sync = true;
        }
        if self.dirty_since_sync {
            #[cfg(target_os = "linux")]
            if self.use_uring {
                use std::os::fd::AsRawFd;
                scheduler::io_ops::fsync(self.cur.as_raw_fd()).await?;
            } else {
                self.cur.sync_data()?;
            }
            #[cfg(not(target_os = "linux"))]
            {
                // Windows MVP 始终使用 StdFs；配置层不会允许 io_uring。
                self.cur.sync_data()?;
            }
            self.dirty_since_sync = false;
        }
        self.last_sync = std::time::Instant::now();
        Ok(())
    }

    /// 刷盘快照触发时刻调用 (**先 seal 后快照的同轮内**, 无并发写间隙):
    /// cur 段结束进 sealed 列表, 开新段. buf 随 seal 落入旧段 (不强制 fsync —
    /// periodic 档尾部未 sync 属窗口语义, strict 档此刻 buf 必已同步).
    pub fn seal(&mut self) -> io::Result<()> {
        if !self.buf.is_empty() {
            self.cur.write_all(&self.buf)?;
            self.buf.clear();
            self.dirty_since_sync = true;
        }
        self.sealed
            .push(Self::seg_path(&self.dir, self.shard_id, self.cur_seq));
        self.cur_seq += 1;
        self.cur = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(Self::seg_path(&self.dir, self.shard_id, self.cur_seq))?;
        self.dirty_since_sync = false; // 新段无未 sync 内容 (旧段丢弃在即)
        Ok(())
    }

    /// meta flush 完成后调用: sealed 段覆盖的记录已由 chunk+meta 持久化, 删除.
    pub fn drop_sealed(&mut self) {
        for p in self.sealed.drain(..) {
            let _ = std::fs::remove_file(&p);
        }
    }

    /// sealed 段总字节数 (WAL 保留上限判据).
    pub fn sealed_bytes(&self) -> u64 {
        self.sealed
            .iter()
            .filter_map(|p| std::fs::metadata(p).ok())
            .map(|m| m.len())
            .sum()
    }

    /// 正常关闭时调用: 全量已落盘, 删除全部段 (含 cur, 重启免重放).
    pub fn purge_all(&mut self) {
        self.buf.clear();
        self.drop_sealed();
        let _ = std::fs::remove_file(Self::seg_path(&self.dir, self.shard_id, self.cur_seq));
    }

    /// 重放完成后调用: 删除给定重放源段文件 (重放产物由后续正常刷盘持久化).
    pub fn purge_replayed(paths: &[PathBuf]) {
        for p in paths {
            let _ = std::fs::remove_file(p);
        }
    }
}
