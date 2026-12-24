use std::io;
use std::path::Path;

use crate::file_at::FileAt;
use crate::meta_cache::MetaCache;
use crate::types::{PidLocation, offset_to_pid_sized};

use super::types::*;

/// 本实例唯一的匿名 meta 文件 (仅"库目录不存在"这一兜底路径使用).
///
/// 文件名带 pid + 纳秒时间戳 (多实例不撞名), 打开后立即 unlink: 文件仅由 fd
/// 存活 → 无固定共享路径 (不会多实例互踩), 无文件系统残留 (关闭即回收),
/// 内容随进程退出自然丢弃 (该路径本就无持久化语义).
pub(super) fn open_ephemeral_mate() -> io::Result<MetaCache> {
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
pub(super) fn collect_block_files(block_dir: &Path) -> io::Result<Vec<(u32, std::path::PathBuf)>> {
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
                .filter(|(file_id, _)| *file_id < crate::extent::EXTENT_FILE_ID_BASE)
        })
        .collect();
    files.sort_by_key(|(fid, _)| *fid);
    Ok(files)
}

/// Recovery scans at the 4 KiB common denominator. Pages declare their
/// runtime size in the header; the page format encodes the default 16 KiB size
/// as zero. This finds every supported layout without changing directories.
const SCAN_UNIT: usize = 4 * 1024;
const SCAN_UNITS_PER_CHUNK: usize = CHUNK_SIZE as usize / SCAN_UNIT;

#[derive(Default)]
pub(super) struct ScanSummary {
    pub(super) max_vpid: u64,
    pub(super) last_pid: (u32, u8, u16),
    pub(super) seen_any: bool,
    /// Highest slot observed for each runtime page size.
    pub(super) last_by_size: std::collections::HashMap<usize, (u32, u8, u16)>,
    /// Page sizes observed in each physical chunk. More than one size means
    /// the chunk was recycled and no size stream may resume into it.
    pub(super) chunk_sizes: std::collections::HashMap<(u32, u8), std::collections::HashSet<usize>>,
}

/// 扫描所有 .block 文件, 从 page header 提取 vpid, 填 MetaCache (覆盖 mate).
pub(super) fn scan_block_files(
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
#[cfg(test)]
pub(super) fn scan_block_file(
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
            // 1..=5 are the btree/meta/overflow pages; 6..=7 are the vector
            // root / metadata-chain pages. Chain pages are allocated by
            // `pager.create` and referenced only from a root page, so a crash
            // between "chain page reached disk" and "page.mate flushed" would
            // leave that reference dangling unless recovery can rebuild the
            // vpid mapping from the page header itself. VectorExtent (8) stays
            // out: extent pages live in the reserved high file-id range that
            // `collect_block_files` filters out, and must never feed the vpid
            // high-water computation.
            if !(1..=7).contains(&page_type_byte) {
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
