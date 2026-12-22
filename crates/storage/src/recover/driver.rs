use std::io;
use std::path::{Path, PathBuf};

use crate::alloc::{PidAllocator, VpidAllocator};
use crate::meta_cache::MetaCache;
use crate::types::{PidLocation, pages_per_chunk_for};

use super::scan::{collect_block_files, open_ephemeral_mate, scan_block_files};
use super::types::*;

/// 启动 recover: 直接加载 `block_dir/page.mate` + 扫描 `block_dir/*.block`.
///
/// 显式直达目录模式适用于单 db 单 shard 调用方；不会推断或回退到其他布局。
pub fn recover(block_dir: &Path) -> io::Result<RecoveredState> {
    recover_with_log(block_dir, false)
}

/// ⭐ meta log (实验): 指定是否启用日志继续追加.
pub fn recover_with_log(block_dir: &Path, meta_log: bool) -> io::Result<RecoveredState> {
    recover_dir_with_log(block_dir, meta_log)
}

/// ⭐ T12.12 公开 API: 按 `(block_root, db_name, shard_id)` 定位单 db 单 shard 目录
/// 并 recover.
///
/// **路径格式** (plan §1, T12 阶段 4 引入):
/// ```text
/// block_root/
/// └── {db_name}/              ← e.g. "default"
///     └── shard_{N}/          ← e.g. "shard_0"
///         ├── 000001.block
///         ├── 000002.block
///         └── page.mate
/// ```
///
/// 该 API 只接受上述 shard 目录布局；`block_root` 本身不会被视为 block_dir。
pub fn recover_for_shard(
    block_root: &Path,
    db_name: &str,
    shard_id: u32,
) -> io::Result<RecoveredState> {
    recover_for_shard_with_log(block_root, db_name, shard_id, false)
}

/// ⭐ meta log (实验): recover + 日志开关.
///
/// `meta_log=false` 且目录存在 `page.metlog.*` 时, `MetaCache::open_with_log`
/// 会先把日志尾巴合并进 mate 再删段.
pub fn recover_for_shard_with_log(
    block_root: &Path,
    db_name: &str,
    shard_id: u32,
    meta_log: bool,
) -> io::Result<RecoveredState> {
    let shard_dir = shard_dir_path(block_root, db_name, shard_id);
    recover_dir_with_log(&shard_dir, meta_log)
}

fn recover_dir_with_log(block_dir: &Path, meta_log: bool) -> io::Result<RecoveredState> {
    let mate_path = block_dir.join("page.mate");
    // ⭐ 审计 P2 (2026-10-17): 旧实现在 page.mate 缺失时用**固定共享路径**
    // `/tmp/nexus_recover_empty.mate` 兜底, 有两个严重后果:
    //   1) `.block` 有数据但 page.mate 丢失 → 直接返回空 meta, 扫描被跳过:
    //      存量页全部变孤儿, 且 pid/vpid 水位归零 → 新写入覆写 .block 里的
    //      活页 (静默数据损坏);
    //   2) 多实例 (多进程/多测试) 打开同一 /tmp 文件 → 同步 flush_dirty 互相
    //      覆写, 且与异步刷盘路径 (block_dir/page.mate) 分家 → 重启丢元数据.
    // 新实现: 直接在库目录开/建 page.mate (MetaCache::open 自带 create(true)),
    // 元数据落点与异步刷盘一致; 只有库目录本身不存在 (调用方未
    // create_if_missing 的全新路径, 无 .block 可扫) 时才回退到本实例唯一的
    // 匿名临时文件 (见 `open_ephemeral_mate`).
    let mut meta = match MetaCache::open_with_log(&mate_path, meta_log) {
        Ok(meta) => meta,
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            // 库目录都不存在 → 无 .block 可扫, 返回空状态 (保持旧契约).
            return Ok(RecoveredState {
                meta: open_ephemeral_mate()?,
                vpid_alloc: VpidAllocator::new(0),
                pid_alloc: PidAllocator::new(0, 0, 0),
                next_vpid: 0,
                next_file_id: 0,
            });
        }
        Err(e) => return Err(e),
    };

    // 1. page.mate 已加载进 MetaCache 作为初值 (⭐ G3: mate 是主源 — meta
    //    异步刷盘后最多落后一轮, 且 free-chunk 延迟复用保证 mate 未确认前
    //    旧位置数据仍有效).

    // 2. 收集 .block 文件, 按 file_id 升序 (G4 后可能有 file_id 空洞, 天然兼容)
    let block_files = collect_block_files(block_dir)?;

    // 3. ⭐ 扫描 .block 文件提取 (vpid → pid) 候选.
    //    ⭐ G3 主源切换: chunk 复用后 "pid 越大越新" 不再成立, 扫描 union
    //    覆盖 meta 会把死页当新数据. 改为: **meta 有记录的 vpid 以 meta 为准**,
    //    扫描仅补 meta 缺失的 vpid (crash 窗口内首次写入、mate 尚未记录的页).
    //    丢失窗口 = 上次 meta 刷盘以来的更新 (≤ 一个刷盘周期, 与周期持久化承诺一致).
    let mut fill: std::collections::HashMap<u64, PidLocation> = std::collections::HashMap::new();
    let scan = scan_block_files(&block_files, &mut fill)?;
    let max_vpid = scan.max_vpid;
    let last_pid = scan.last_pid;
    let seen_any = scan.seen_any;
    for (vpid, pid) in fill {
        // ⭐ 大 value: has_record 含墓碑 (PID_FREED) — 已释放的溢出页 vpid
        // 磁盘上仍残留旧 header, 回填会把死页"复活"为活页 (存储泄漏).
        if !meta.has_record(vpid) {
            meta.write(vpid, pid);
        }
        // meta 已有记录 (活或墓碑): 扫描候选可能是历史死页或复用后新写
        // (无法区分), 以 meta 一致点为准, 跳过.
    }

    // 4. 推导 alloc 起点 (vpid 水位取扫描与 mate 两者较大 — mate 可能含
    //    扫描不信任的 Internal 页 vpid; 注意用已分配 slot 而非数组水位,
    //    mate 文件可能预分配全零区)
    let scan_next_vpid = if seen_any { max_vpid + 1 } else { 0 };
    let mate_next_vpid = meta.iter_allocated().map(|(v, _)| v + 1).max().unwrap_or(0);
    let next_vpid = scan_next_vpid.max(mate_next_vpid);
    let next_file_id = if seen_any { last_pid.0 + 1 } else { 0 };
    let mut pid_alloc = if seen_any {
        let mut alloc = PidAllocator::empty();
        for (&page_size, &(file_id, chunk_idx, last_slot)) in &scan.last_by_size {
            let sizes = scan.chunk_sizes.get(&(file_id, chunk_idx));
            let homogeneous = sizes.is_some_and(|set| set.len() == 1 && set.contains(&page_size));
            let next_page = if homogeneous {
                last_slot + 1
            } else {
                // A recycled chunk may contain stale pages of several sizes.
                // Never resume a slot stream into it; force rotation to a
                // fresh/free chunk on the next allocation.
                pages_per_chunk_for(page_size) as u16
            };
            alloc.set_initial_for_page_size(page_size, file_id, chunk_idx, next_page);
        }
        alloc
    } else {
        PidAllocator::new(0, 0, 0)
    };

    // 4b. ⭐ Phase B: pid.state 快速路径 — 上次 flush 持久化的 pid_alloc 水位.
    //     与扫描推导取较大值 (pid.state 可能落后于崩溃前未 flush 的写入;
    //     扫描也可能落后于已 flush 但 magic 已被后续格式覆盖的边界).
    //     chunk_id = pid/64 的快速定位语义: 水位直接给出 (file, chunk, page).
    let pid_state_path = block_dir.join("pid.state");
    if let Ok(bytes) = std::fs::read(&pid_state_path)
        && bytes.len() == 8
    {
        let saved = PidLocation::from_bytes(&bytes[..8].try_into().expect("8B"));
        let saved_tuple = (saved.file_id, saved.chunk_idx, saved.page_idx);
        let cur = pid_alloc.current();
        let scanned_tuple = (cur.0, cur.1, cur.2 as u16);
        let saved_size = crate::types::pid_page_size(&saved);
        let saved_chunk_matches_size = scan
            .chunk_sizes
            .get(&(saved.file_id, saved.chunk_idx))
            .is_none_or(|set| set.len() == 1 && set.contains(&saved_size));
        // ⭐ 2026-10-17 (审计 P2): page_idx 的有效上界按页大小动态计算.
        if saved_tuple > scanned_tuple
            && saved.page_idx < pages_per_chunk_for(saved_size) as u16
            && saved_chunk_matches_size
        {
            pid_alloc.set_initial_for_page_size(
                saved_size,
                saved.file_id,
                saved.chunk_idx,
                saved.page_idx,
            );
        }
    }

    Ok(RecoveredState {
        meta,
        vpid_alloc: VpidAllocator::new(next_vpid),
        pid_alloc,
        next_vpid,
        next_file_id,
    })
}

/// 拼出单 db 单 shard 目录: `{block_root}/{db_name}/shard_{N}`.
pub fn shard_dir_path(block_root: &Path, db_name: &str, shard_id: u32) -> PathBuf {
    block_root.join(db_name).join(format!("shard_{shard_id}"))
}
