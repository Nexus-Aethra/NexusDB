//! T7 recover: 启动时从 .block 扫描重建 MetaCache + Allocator 状态 (DESIGN §4.7).
//!
//! 流程 (DESIGN §3.0.3 union 语义):
//! 1. **加载 page.mate** 进 MetaCache 作为初值 (可能 stale).
//! 2. **扫描 .block 文件** (按 file_id 升序), 对每个 page 读 header 找 vpid.
//! 3. 把找到的 (vpid, pid) 写入 MetaCache (覆盖 mate 同 vpid 条目).
//! 4. 推导 alloc 状态: max_vpid, last_pid (max file_id/chunk_idx/page_idx).
//!
//! ## page header layout (DESIGN §4.2.3)
//!
//! - [0x00..0x04] magic "LCBP"
//! - [0x04]       page_type (1=Meta, 2=Internal, 3=Leaf)
//! - [0x14..0x18] version (4B LE)
//! - [0x18..0x20] vpid (8B LE)
//!
//! recover 扫 .block 时跳过:
//! - 无 magic 的 page (空 page 或损坏)
//! - page_type 越界的 page (corrupted)
//!
//! 遇到第一个 invalid page 停止扫描该 block (TDD 简化, T11 polish 加 union 容错).
//!
//! ## 单线程使用
//!
//! recover 调用方保证单线程使用 (per-shard thread), 沿用 MetaCache 契约.

use std::io;
use std::io::Read;
use std::path::{Path, PathBuf};

use crate::alloc::{PidAllocator, VpidAllocator};
use crate::file_at::FileAt;
use crate::meta_cache::MetaCache;
use crate::types::{
    DEFAULT_DB_NAME, DEFAULT_SHARD_ID, PidLocation, offset_to_pid_sized, pages_per_chunk_for,
};

/// Page magic "LCBP" = [0x4C, 0x43, 0x42, 0x50].
const PAGE_MAGIC: [u8; 4] = [0x4C, 0x43, 0x42, 0x50];

/// block file 大小: 10MB (DESIGN §4.3.1).
const BLOCK_FILE_SIZE: u64 = 10 * 1024 * 1024;

/// chunk 大小: 1MB.
const CHUNK_SIZE: u64 = 1024 * 1024;

/// 单 chunk 的 page 数: 64 (1MB / 16KB).
const PAGES_PER_CHUNK: usize = 64;

/// 每 block 的 chunk 数: 10.
const CHUNKS_PER_BLOCK: u64 = 10;

// =====================================================================
// RecoveredState
// =====================================================================

/// recover 产出: 重建后的 MetaCache + 分配器状态.
pub struct RecoveredState {
    /// 重建后的 vpid → pid 映射.
    /// - 已包含 page.mate 加载的初值
    /// - 已被 .block scan 覆盖 (新数据权威)
    pub meta: MetaCache,

    /// vpid 分配器: next_vpid 已设为 max(seen vpid) + 1.
    pub vpid_alloc: VpidAllocator,

    /// pid 分配器: 指向活跃 block 最后一个 chunk + page_idx 末尾.
    pub pid_alloc: PidAllocator,

    /// 下一个待分配 vpid (冗余字段, 方便 caller 不必 move vpid_alloc 也能拿到).
    pub next_vpid: u64,

    /// 下一个要创建的 block file id (max(seen file_id) + 1).
    ///
    /// ⭐ 审计 P3-13 (2026-10-17): **观测字段** — 生产写入路径用的是
    /// `pid_alloc.current().0` (当前活跃 block), 因为新页要追加进活跃 block
    /// 而不是新开一个; 本字段是"恢复看到的高水位", 供测试/工具断言与人工
    /// 核对 (recover_tests 大量断言), 不作为分配依据.
    pub next_file_id: u32,
}

// =====================================================================
// 公开 API: recover(block_dir)
// =====================================================================

/// 启动 recover: 加载 `page.mate` (作为初值) + 扫描 `.block` 文件重建.
///
/// **Compat API**: 单 db 模式直接传 block_dir. 仍可工作, 内部委托给 `recover_for_shard`.
///
/// **新代码推荐用**: `recover_for_shard(block_root, shard_id)` 走
/// `block_root/default/shard_{N}/` 路径, 跟 T12.13 多 db 命名空间统一.
pub fn recover(block_dir: &Path) -> io::Result<RecoveredState> {
    recover_with_log(block_dir, false)
}

/// ⭐ meta log (实验): 指定是否启用日志继续追加.
pub fn recover_with_log(block_dir: &Path, meta_log: bool) -> io::Result<RecoveredState> {
    recover_for_shard_with_log(block_dir, DEFAULT_DB_NAME, DEFAULT_SHARD_ID, meta_log)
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
/// **单 db 兼容**: 调用方传 `("default", 0)`, 路径 = `block_root/default/shard_0/`.
/// 等价于旧 `block_dir = block_root/default/shard_0/` 用法.
///
/// **Compat 模式**: 如果 `block_root` 本身直接是 block_dir (即里面已经有 `page.mate`
/// 或 `.block` 文件, 没有 `db_name/shard_N/` 子目录), 自动 fallback 到旧行为.
/// 这保证旧测试用 `OpenOptions::default().block_dir = "./data"` 直接当 block_dir 用
/// 时仍然能 recover (而不要求先建子目录).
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
/// 会先把日志尾巴合并进 mate 再删段 (数据安全 + 旧路径兼容).
pub fn recover_for_shard_with_log(
    block_root: &Path,
    db_name: &str,
    shard_id: u32,
    meta_log: bool,
) -> io::Result<RecoveredState> {
    let shard_dir = shard_dir_path(block_root, db_name, shard_id);

    // 优先用 shard_dir; 如果不存在, 但 block_root 直接是旧 block_dir, fallback.
    let block_dir: PathBuf = if shard_dir.exists() {
        shard_dir
    } else if block_root.join("page.mate").exists() || has_any_block(block_root) {
        // 旧 layout: block_root 就是 block_dir (OpenOptions::default 单 db 模式)
        block_root.to_path_buf()
    } else {
        // 全新 db, 用 shard_dir (后面会 ensure created)
        shard_dir
    };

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
    let block_files = collect_block_files(&block_dir)?;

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
        let saved_chunk_legacy = scan
            .chunk_sizes
            .get(&(saved.file_id, saved.chunk_idx))
            .is_none_or(|set| set.len() == 1 && set.contains(&saved_size));
        // ⭐ 2026-10-17 (审计 P2): page_idx 的有效上界按页大小动态计算.
        if saved_tuple > scanned_tuple
            && saved.page_idx < pages_per_chunk_for(saved_size) as u16
            && saved_chunk_legacy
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

/// 检查 `dir` 是否有任何 `.block` 文件 (compat 探测).
fn has_any_block(dir: &Path) -> bool {
    if !dir.exists() {
        return false;
    }
    std::fs::read_dir(dir)
        .map(|rd| {
            rd.filter_map(|e| e.ok())
                .any(|e| e.file_name().to_string_lossy().ends_with(".block"))
        })
        .unwrap_or(false)
}

// =====================================================================
// 内部 helper
// =====================================================================

/// 本实例唯一的匿名 meta 文件 (仅"库目录不存在"这一兜底路径使用).
///
/// 文件名带 pid + 纳秒时间戳 (多实例不撞名), 打开后立即 unlink: 文件仅由 fd
/// 存活 → 无固定共享路径 (不会多实例互踩), 无文件系统残留 (关闭即回收),
/// 内容随进程退出自然丢弃 (该路径本就无持久化语义).
fn open_ephemeral_mate() -> io::Result<MetaCache> {
    let unique = format!(
        "nexus_recover_empty_{}_{}.mate",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0)
    );
    let path = std::env::temp_dir().join(unique);
    let meta = MetaCache::open(&path)?;
    // POSIX: unlink 后已打开的 fd 继续有效, 仅名字从文件系统消失.
    let _ = std::fs::remove_file(&path);
    Ok(meta)
}

/// 收集 block_dir 内所有 `.block` 文件, 按 file_id 升序返回.
///
/// 文件名格式: `{file_id+1:06}.block`, 如 `000001.block` (file_id 0).
fn collect_block_files(block_dir: &Path) -> io::Result<Vec<(u32, std::path::PathBuf)>> {
    if !block_dir.exists() {
        return Ok(Vec::new());
    }

    let mut files: Vec<(u32, std::path::PathBuf)> = std::fs::read_dir(block_dir)?
        .filter_map(|e| e.ok())
        .filter_map(|e| {
            let name = e.file_name().to_string_lossy().to_string();
            if !name.ends_with(".block") {
                return None;
            }
            // 解析 "{file_id+1:06}.block" 前缀
            let prefix = name.trim_end_matches(".block");
            prefix
                .parse::<u32>()
                .ok()
                .map(|n| (n.saturating_sub(1), e.path()))
        })
        .collect();
    files.sort_by_key(|(fid, _)| *fid);
    Ok(files)
}

/// Recovery scans at the 4 KiB common denominator. New pages declare
/// their runtime size in the header; legacy pages declare zero, which means
/// 16 KiB. This finds every supported layout without changing old directories.
const SCAN_UNIT: usize = 4 * 1024;
const SCAN_UNITS_PER_CHUNK: usize = CHUNK_SIZE as usize / SCAN_UNIT;

#[derive(Default)]
struct ScanSummary {
    max_vpid: u64,
    last_pid: (u32, u8, u16),
    seen_any: bool,
    /// Highest slot observed for each runtime page size.
    last_by_size: std::collections::HashMap<usize, (u32, u8, u16)>,
    /// Page sizes observed in each physical chunk. More than one size means
    /// the chunk was recycled and no size stream may resume into it.
    chunk_sizes: std::collections::HashMap<(u32, u8), std::collections::HashSet<usize>>,
}

/// 扫描所有 .block 文件, 从 page header 提取 vpid, 填 MetaCache (覆盖 mate).
fn scan_block_files(
    files: &[(u32, std::path::PathBuf)],
    fill: &mut std::collections::HashMap<u64, PidLocation>,
) -> io::Result<ScanSummary> {
    let mut out = ScanSummary::default();
    for (file_id, path) in files {
        let block = scan_block_file_summary(*file_id, path, fill)?;
        out.max_vpid = out.max_vpid.max(block.max_vpid);
        if block.seen_any && (!out.seen_any || is_pid_after(block.last_pid, out.last_pid)) {
            out.last_pid = block.last_pid;
        }
        out.seen_any |= block.seen_any;
        for (page_size, last) in block.last_by_size {
            let entry = out.last_by_size.entry(page_size).or_insert(last);
            if is_pid_after(last, *entry) {
                *entry = last;
            }
        }
        for (key, sizes) in block.chunk_sizes {
            out.chunk_sizes.entry(key).or_default().extend(sizes);
        }
    }
    if !out.seen_any {
        out.max_vpid = 0;
        out.last_pid = (0, 0, 0);
    }
    Ok(out)
}

/// Compatibility wrapper used by unit tests.
fn scan_block_file(
    file_id: u32,
    path: &Path,
    fill: &mut std::collections::HashMap<u64, PidLocation>,
) -> io::Result<(u64, (u32, u8, u16), bool)> {
    let summary = scan_block_file_summary(file_id, path, fill)?;
    Ok((summary.max_vpid, summary.last_pid, summary.seen_any))
}

/// Scan one block file at 4 KiB granularity, skipping each declared page after
/// its header so payload bytes can never be mistaken for another page header.
fn scan_block_file_summary(
    file_id: u32,
    path: &Path,
    fill: &mut std::collections::HashMap<u64, PidLocation>,
) -> io::Result<ScanSummary> {
    let f = std::fs::File::open(path)?;
    let mut buf = [0u8; SCAN_UNIT];
    let mut out = ScanSummary::default();

    for chunk_idx in 0..CHUNKS_PER_BLOCK {
        let mut unit_idx = 0usize;
        while unit_idx < SCAN_UNITS_PER_CHUNK {
            let off = chunk_idx * CHUNK_SIZE + (unit_idx as u64) * SCAN_UNIT as u64;
            match f.read_exact_at(&mut buf, off) {
                Ok(()) => {}
                Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => {
                    return Ok(out);
                }
                Err(e) => return Err(e),
            }
            if buf[0..4] != PAGE_MAGIC {
                unit_idx += 1;
                continue;
            }
            let page_type_byte = buf[4];
            if !(1..=5).contains(&page_type_byte) {
                unit_idx += 1;
                continue;
            }
            let Some(page_size) = page::page_declared_page_size(&buf) else {
                unit_idx += 1;
                continue;
            };
            let page_units = page_size / SCAN_UNIT;
            if page_units == 0 || unit_idx + page_units > SCAN_UNITS_PER_CHUNK {
                unit_idx += 1;
                continue;
            }
            let page_idx = (unit_idx / page_units) as u16;
            let pid = offset_to_pid_sized(file_id, chunk_idx as u8, page_idx, page_size);
            let trust_vpid_field = page_type_byte != 2;
            let vpid = u64::from_le_bytes(buf[0x18..0x20].try_into().unwrap());
            if trust_vpid_field {
                fill.insert(vpid, pid);
                out.max_vpid = out.max_vpid.max(vpid);
            }
            out.chunk_sizes
                .entry((file_id, chunk_idx as u8))
                .or_default()
                .insert(page_size);
            let last =
                out.last_by_size
                    .entry(page_size)
                    .or_insert((file_id, chunk_idx as u8, page_idx));
            if is_pid_after((file_id, chunk_idx as u8, page_idx), *last) {
                *last = (file_id, chunk_idx as u8, page_idx);
            }
            let cur = (file_id, chunk_idx as u8, page_idx);
            if !out.seen_any || is_pid_after(cur, out.last_pid) {
                out.last_pid = cur;
            }
            out.seen_any = true;
            unit_idx += page_units;
        }
    }
    Ok(out)
}

/// 比较 (file_id, chunk_idx, page_idx) 字典序, a > b?
fn is_pid_after(a: (u32, u8, u16), b: (u32, u8, u16)) -> bool {
    if a.0 != b.0 {
        return a.0 > b.0;
    }
    if a.1 != b.1 {
        return a.1 > b.1;
    }
    a.2 > b.2
}

// 抑制 unused 警告
#[allow(dead_code)]
fn _unused_read_import() {
    let _ = std::io::stdin().read(&mut [0u8; 1]);
}

// =====================================================================
// 单元测试
// =====================================================================

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn collect_block_files_empty_dir() {
        let tmp = tempfile::tempdir().unwrap();
        let files = collect_block_files(tmp.path()).unwrap();
        assert!(files.is_empty());
    }

    #[test]
    fn collect_block_files_picks_correct_files() {
        let tmp = tempfile::tempdir().unwrap();
        for id in &[3u32, 1, 2] {
            let path = tmp.path().join(format!("{:06}.block", id));
            std::fs::File::create(&path).unwrap();
        }
        // 干扰文件
        std::fs::File::create(tmp.path().join("not_a_block.txt")).unwrap();
        std::fs::File::create(tmp.path().join("page.mate")).unwrap();

        let files = collect_block_files(tmp.path()).unwrap();
        let fids: Vec<u32> = files.iter().map(|(fid, _)| *fid).collect();
        assert_eq!(fids, vec![0, 1, 2], "应按 file_id 升序, 过滤非 .block");
    }

    #[test]
    fn recover_with_missing_dir_returns_empty_state() {
        let missing = std::env::temp_dir().join("nexus_recover_missing_dir_xyz");
        let _ = std::fs::remove_dir_all(&missing);

        let state = recover(&missing).expect("recover missing dir ok");
        assert_eq!(state.next_vpid, 0);
        assert_eq!(state.next_file_id, 0);
    }

    #[test]
    fn scan_block_file_empty_block() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("000001.block");
        // 10MB 全 0
        let f = std::fs::File::create(&path).unwrap();
        f.set_len(BLOCK_FILE_SIZE).unwrap();
        drop(f);

        let mut fill = std::collections::HashMap::new();
        let (max_vpid, last_pid, seen_any) = scan_block_file(0, &path, &mut fill).unwrap();
        assert_eq!(max_vpid, 0);
        assert_eq!(last_pid, (0, 0, 0));
        assert!(!seen_any);
        assert!(fill.is_empty());
    }

    // =================================================================
    // T12.12 单元测试: recover_for_shard 路径拼接 + compat fallback
    // =================================================================

    #[test]
    fn shard_dir_path_format() {
        // 标准拼接: {block_root}/{db_name}/shard_{N}
        let p = shard_dir_path(Path::new("/data"), "app", 0);
        assert_eq!(p, PathBuf::from("/data/app/shard_0"));

        let p = shard_dir_path(Path::new("/var/lib/nx"), "logs", 3);
        assert_eq!(p, PathBuf::from("/var/lib/nx/logs/shard_3"));
    }

    #[test]
    fn recover_for_shard_compat_fallback_to_block_dir() {
        // 旧 layout: block_root 本身就是 block_dir (有 page.mate)
        let tmp = tempfile::tempdir().unwrap();
        let mate = tmp.path().join("page.mate");
        std::fs::File::create(&mate)
            .unwrap()
            .set_len(10 * 1024 * 1024)
            .unwrap();
        let block = tmp.path().join("000001.block");
        std::fs::File::create(&block)
            .unwrap()
            .set_len(BLOCK_FILE_SIZE)
            .unwrap();

        // 传 (block_root, "default", 0) → block_root/default/shard_0 不存在
        // 但 block_root 本身有 page.mate → fallback 到 block_root 直接
        let state = recover_for_shard(tmp.path(), "default", 0).expect("compat fallback ok");
        assert_eq!(state.next_vpid, 0, "空库 → next_vpid = 0");
        assert_eq!(state.next_file_id, 0, "空库 → next_file_id = 0");
    }

    #[test]
    fn recover_for_shard_finds_shard_dir_layout() {
        // 新 layout: block_root/{db_name}/shard_{N}/
        let tmp = tempfile::tempdir().unwrap();
        let shard_dir = tmp.path().join("default").join("shard_0");
        std::fs::create_dir_all(&shard_dir).unwrap();
        let mate = shard_dir.join("page.mate");
        std::fs::File::create(&mate)
            .unwrap()
            .set_len(10 * 1024 * 1024)
            .unwrap();
        let block = shard_dir.join("000001.block");
        std::fs::File::create(&block)
            .unwrap()
            .set_len(BLOCK_FILE_SIZE)
            .unwrap();

        let state = recover_for_shard(tmp.path(), "default", 0).expect("shard layout recover ok");
        assert_eq!(state.next_vpid, 0, "空库 → next_vpid = 0");
        assert_eq!(state.next_file_id, 0, "空库 → next_file_id = 0");
    }

    #[test]
    fn recover_for_shard_picks_correct_shard() {
        // 验证 shard_id 真的影响路径: shard_0 vs shard_1 各自独立
        let tmp = tempfile::tempdir().unwrap();
        for shard_id in 0..2u32 {
            let shard_dir = tmp.path().join("default").join(format!("shard_{shard_id}"));
            std::fs::create_dir_all(&shard_dir).unwrap();
            std::fs::File::create(shard_dir.join("page.mate"))
                .unwrap()
                .set_len(10 * 1024 * 1024)
                .unwrap();
            std::fs::File::create(shard_dir.join("000001.block"))
                .unwrap()
                .set_len(BLOCK_FILE_SIZE)
                .unwrap();
        }

        // shard_0 和 shard_1 都能独立 recover
        let s0 = recover_for_shard(tmp.path(), "default", 0).unwrap();
        let s1 = recover_for_shard(tmp.path(), "default", 1).unwrap();
        assert_eq!(s0.next_vpid, 0);
        assert_eq!(s1.next_vpid, 0);
    }

    #[test]
    fn recover_for_shard_missing_dir_returns_empty() {
        // 完全不存在的路径 → next_vpid=0, next_file_id=0
        let missing = std::env::temp_dir().join("nexus_recover_for_shard_missing_xyz");
        let _ = std::fs::remove_dir_all(&missing);

        let state =
            recover_for_shard(&missing, "default", 0).expect("recover_for_shard missing dir ok");
        assert_eq!(state.next_vpid, 0);
        assert_eq!(state.next_file_id, 0);
    }
}
