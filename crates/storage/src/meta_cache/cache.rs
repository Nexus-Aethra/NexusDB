use std::fs::File;
use std::io;
use std::io::Read;
use std::path::Path;

use crate::types::{DbId, META_PID, PidLocation};

use super::bits::{bit_popcount, bit_set};
use super::types::{SLOTS_PER_WINDOW, SUB_SLOTS};

pub struct MetaCache {
    /// 平坦 slot 数组, 索引 = vpid. 懒扩容 (write 越界时 resize).
    pub(super) slots: Vec<PidLocation>,
    /// 脏区标记, 索引 = (vpid / SLOTS_PER_WINDOW), 每窗 128 位
    /// (第 i 位 = 子区 i). 与 slots 同步扩容.
    pub(super) dirty_sub: Vec<[u64; 2]>,
    /// 快照已入队未确认 (去重: 防两个协程乱序写同 offset).
    pub(super) in_flight_sub: Vec<[u64; 2]>,
    /// page.mate fd (同步 flush 路径用).
    pub(super) mate_file: File,
}

const META_VPID_DEFAULT: u64 = 0;

impl MetaCache {
    /// ⭐ open: 整读 page.mate 进平坦数组 (全量缓存).
    ///
    /// 全零 slot 保留在数组里 (read 按 `flags()==0` 返回 None).
    /// 已移除的实验性 meta log 段若残留则显式报错, 避免静默忽略未合并的
    /// 元数据更新. 只检查由当前 mate 文件名主干派生的精确前缀, 避免误伤
    /// 共享目录 (如 $TMPDIR) 中其他库的 metlog 残留.
    pub fn open(mate_path: &Path) -> io::Result<Self> {
        if let Some(dir) = mate_path.parent()
            && let Some(stem) = mate_path
                .file_name()
                .and_then(|name| Path::new(name).file_stem())
                .and_then(|stem| stem.to_str())
            && let Ok(entries) = std::fs::read_dir(dir)
        {
            let legacy_prefix = format!("{stem}.metlog.");
            for entry in entries.flatten() {
                let name = entry.file_name();
                if name.to_str().is_some_and(|n| n.starts_with(&legacy_prefix)) {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!(
                            "legacy meta log segment {} left by deprecated NEXUSDB_META_LOG experiment found; remove it manually before opening",
                            entry.path().display()
                        ),
                    ));
                }
            }
        }
        // 重要: truncate(false) — 保留已存在 page.mate 内容
        let mut mate_file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(mate_path)?;

        let mut bytes = Vec::new();
        mate_file.read_to_end(&mut bytes)?;
        let slot_count = bytes.len() / 8; // 尾部非 8B 残片忽略 (正常不出现)
        let mut slots = Vec::with_capacity(slot_count);
        for i in 0..slot_count {
            let chunk: &[u8; 8] = bytes[i * 8..i * 8 + 8].try_into().expect("8B slot");
            slots.push(PidLocation::from_bytes(chunk));
        }
        let window_count = slot_count.div_ceil(SLOTS_PER_WINDOW);
        Ok(Self {
            slots,
            dirty_sub: vec![[0u64; 2]; window_count],
            in_flight_sub: vec![[0u64; 2]; window_count],
            mate_file,
        })
    }

    /// ⭐ vpid-only API: 读 vpid → PidLocation. 纯内存索引.
    /// 越界 / 未分配 (flags=0) → None.
    pub fn read(&mut self, vpid: u64) -> Option<PidLocation> {
        self.peek(vpid)
    }

    /// 不可变读 (G1: ChunkLiveness::rebuild_from_meta 等遍历场景用).
    /// 墓碑 slot (PID_FREED, 溢出页已释放) 同样返回 None — 页已死.
    pub fn peek(&self, vpid: u64) -> Option<PidLocation> {
        let slot = self.slots.get(vpid as usize)?;
        if slot.flags() == 0 || slot.flags() & crate::types::PID_FREED != 0 {
            None
        } else {
            Some(*slot)
        }
    }

    /// ⭐ 大 value: slot 是否有过记录 (含墓碑). recover 扫描回填判据 —
    /// 有记录 (活或墓碑) 的 vpid 以 meta 为准, 扫描不得覆盖;
    /// 否则已释放溢出页会被磁盘残留 header "复活" (存储泄漏).
    pub fn has_record(&self, vpid: u64) -> bool {
        self.slots
            .get(vpid as usize)
            .is_some_and(|s| s.flags() != 0)
    }

    /// ⭐ 大 value: 释放 vpid — 写墓碑 (保留原位置字节, flags 置 PID_FREED).
    /// 持久化随 dirty window 走; read/peek 此后返回 None.
    /// no-op 条件: 越界 / 从未分配 / 已是墓碑.
    pub fn free_slot(&mut self, vpid: u64) {
        let idx = vpid as usize;
        let Some(slot) = self.slots.get(idx) else {
            return;
        };
        if slot.flags() == 0 || slot.flags() & crate::types::PID_FREED != 0 {
            return;
        }
        let tomb = PidLocation {
            file_id: slot.file_id,
            chunk_idx: slot.chunk_idx,
            page_idx: slot.page_idx,
            flags: crate::types::PID_FREED,
        };
        self.slots[idx] = tomb;
        let sub = (idx % SLOTS_PER_WINDOW) / SUB_SLOTS;
        bit_set(&mut self.dirty_sub[idx / SLOTS_PER_WINDOW], sub);
    }

    /// ⭐ G2: 遍历全部已分配 slot (vpid, pid). compact 判活等全扫场景用
    /// (meta 是存活性的 source of truth, 不依赖 page header 自描述).
    pub fn iter_allocated(&self) -> impl Iterator<Item = (u64, PidLocation)> + '_ {
        self.slots
            .iter()
            .enumerate()
            .filter(|(_, s)| s.flags() != 0)
            .map(|(i, s)| (i as u64, *s))
    }

    /// ⭐ vpid-only API: 写 vpid → PidLocation. 懒扩容 + 标脏.
    pub fn write(&mut self, vpid: u64, pid: PidLocation) {
        let idx = vpid as usize;
        self.ensure_capacity(idx + 1);
        self.slots[idx] = pid;
        let sub = (idx % SLOTS_PER_WINDOW) / SUB_SLOTS;
        bit_set(&mut self.dirty_sub[idx / SLOTS_PER_WINDOW], sub);
    }

    /// ⭐ db-aware 签名兼容 (db 忽略, vpid 单空间与持久化一致).
    pub fn read_db(&mut self, _db: DbId, vpid: u64) -> Option<PidLocation> {
        self.read(vpid)
    }

    /// ⭐ db-aware 签名兼容 (db 忽略).
    pub fn write_db(&mut self, _db: DbId, vpid: u64, pid: PidLocation) {
        self.write(vpid, pid);
    }

    /// vpid 是否已分配 (flags != 0). v3 语义: "已分配", 不再是"在 cache 中"
    /// (全量缓存下两者等价于 v2 的持久化视角).
    pub fn contains(&self, vpid: u64) -> bool {
        self.slots
            .get(vpid as usize)
            .map(|s| s.flags() != 0)
            .unwrap_or(false)
    }

    /// db-aware 签名兼容 (db 忽略).
    pub fn contains_db(&self, _db: DbId, vpid: u64) -> bool {
        self.contains(vpid)
    }

    /// slot 数组水位 (= 最大写过的 vpid + 1, 含未分配空洞).
    pub fn len(&self) -> usize {
        self.slots.len()
    }

    pub fn is_empty(&self) -> bool {
        self.slots.is_empty()
    }

    /// 剩余脏子区数 (take 后 > 0 ⟺ 有子区因 in-flight 被延后).
    pub fn dirty_count(&self) -> usize {
        self.dirty_sub.iter().map(bit_popcount).sum()
    }

    /// ⭐ T12.6 stub: 写默认 db 的 MetaPage pid.
    pub fn write_meta_page_default(&mut self) {
        self.write(META_VPID_DEFAULT, META_PID);
    }

    // ---------------------------------------------------------------
    // 内部 helpers
    // ---------------------------------------------------------------
}
