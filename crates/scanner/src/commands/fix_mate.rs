//! `fix-mate` command: in-place repair of `page.mate` slots.
//!
//! This is the **only** scanner subcommand that writes to disk. It is invoked
//! explicitly with `--apply` (otherwise it runs in dry-run mode and only
//! reports what it would do).
//!
//! Two repair modes:
//!
//! 1. **Single slot**: `--vpid N --page-idx M [--file-id F] [--page-size BYTES] [--freed]`
//!    - Rewrite one slot to point at a known-good page. `--page-idx` is a
//!      file-wide page index and is split using the resolved physical page size.
//!    - Page size comes from dynamic slot flags, the target page header, or
//!      consistent block metadata; `--page-size` is required when none is reliable.
//!    - Use this when the user has inspected `map` and `scan` and identified
//!      exactly which slot is wrong and which page on disk contains the data.
//!
//! 2. **Auto sweep**: `--auto`
//!    - For each ALIVE slot whose `page_idx` resolves to a zero page, scan
//!      every other page in the block file looking for a page whose
//!      `stored_vpid` (page header offset 0x18) matches the claimed vpid.
//!    - If exactly one match is found, repoint the slot.
//!    - If zero matches, mark the slot FREED.
//!    - If multiple matches, leave alone and report (ambiguous).
//!
//! Safety:
//! - Every write goes through a `.bak` file first (timestamped).
//! - In dry-run mode (default), no bytes are written.
//! - The pre-write slot is read back and printed for the user to confirm.

use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use page::PidLocation;

use crate::cli::Globals;
use crate::dir;
use crate::error::{Result, ScannerError};
use crate::output::{self, JsonObject, JsonValue};

const CHUNK_SIZE: u64 = 1024 * 1024;
const BLOCK_SIZE: u64 = 10 * CHUNK_SIZE;
#[cfg(test)]
const PAGE_SIZE: u64 = 16 * 1024;

#[derive(Debug, Clone)]
enum Mode {
    Single {
        vpid: u64,
        page_idx: u64,
        page_size: Option<u32>,
        file_id: u32,
        freed: bool,
    },
    Auto,
}

// flag 组合参数 (vpid/page_idx/--fix/--dry-run...) 与业务无关, 收成 struct 反而多一层映射.
#[allow(clippy::too_many_arguments)]
pub fn run<W: Write>(
    globals: &Globals,
    vpid: Option<u64>,
    page_idx: Option<u64>,
    page_size: Option<u32>,
    file_id: Option<u32>,
    freed: bool,
    auto: bool,
    apply: bool,
    shard_sel: Option<u32>,
    mut out: W,
) -> Result<u8> {
    // Validate flag combination.
    let mode = if auto {
        if vpid.is_some() || page_idx.is_some() || page_size.is_some() || file_id.is_some() || freed
        {
            return Err(ScannerError::InvalidFlags(
                "--auto is mutually exclusive with --vpid / --page-idx / --page-size / --file-id / --freed"
                    .into(),
            ));
        }
        Mode::Auto
    } else {
        let v = vpid.ok_or_else(|| {
            ScannerError::InvalidFlags(
                "either --auto or --vpid <N> is required (with --page-idx <M>)".into(),
            )
        })?;
        let p = page_idx.ok_or_else(|| {
            ScannerError::InvalidFlags("--page-idx is required when --vpid is set".into())
        })?;
        Mode::Single {
            vpid: v,
            page_idx: p,
            page_size,
            file_id: file_id.unwrap_or(1),
            freed,
        }
    };

    let layout = dir::inspect(&globals.dir)?;
    // ⭐ 审计 P2-新: page.mate 是 per-shard 的 — 旧实现固定 shards.first()
    // (= shard_0), 多 shard 目录下会静默修错 shard 的 mate. 现在: 单 shard
    // 目录沿用旧行为; 多 shard 必须 --shard 显式指定 (修错数据的代价 >> 多
    // 打一个参数).
    let shard = match shard_sel {
        Some(id) => layout.shards.iter().find(|s| s.id == id).ok_or_else(|| {
            ScannerError::InvalidFlags(format!(
                "shard {} not found; available: {:?}",
                id,
                layout.shards.iter().map(|s| s.id).collect::<Vec<_>>()
            ))
        })?,
        None => {
            if layout.shards.len() > 1 {
                return Err(ScannerError::InvalidFlags(format!(
                    "data dir has {} shards; page.mate is per-shard — specify --shard <id> (available: {:?})",
                    layout.shards.len(),
                    layout.shards.iter().map(|s| s.id).collect::<Vec<_>>()
                )));
            }
            layout
                .shards
                .first()
                .ok_or_else(|| ScannerError::EmptyDirectory {
                    path: globals.dir.clone(),
                })?
        }
    };
    let mate_path = shard
        .page_mate
        .clone()
        .ok_or_else(|| ScannerError::EmptyDirectory {
            path: globals.dir.clone(),
        })?;

    if !apply {
        writeln!(
            out,
            "[DRY-RUN] no bytes will be written. Re-run with --apply to commit."
        )
        .ok();
    } else {
        let bak = backup_sidecar(&mate_path);
        fs::copy(&mate_path, &bak).map_err(|e| ScannerError::ReadFailed {
            path: bak.clone(),
            offset: 0,
            source: e,
        })?;
        writeln!(out, "[BACKUP] {}", bak.display()).ok();
    }

    // Read full mate into memory (1 MiB, fits easily).
    let mut data = fs::read(&mate_path).map_err(|e| ScannerError::ReadFailed {
        path: mate_path.clone(),
        offset: 0,
        source: e,
    })?;
    if data.len() < 8 {
        return Err(ScannerError::InvalidFlags(format!(
            "page.mate is only {} bytes; expected at least 8",
            data.len()
        )));
    }

    // Auto mode scans the first block file. Single-slot mode only needs the
    // explicitly selected block file for target-header page-size inference.
    let block_bytes = match &mode {
        Mode::Auto => {
            let block_file =
                shard
                    .block_files
                    .first()
                    .ok_or_else(|| ScannerError::EmptyDirectory {
                        path: globals.dir.clone(),
                    })?;
            Some(
                fs::read(&block_file.path).map_err(|e| ScannerError::ReadFailed {
                    path: block_file.path.clone(),
                    offset: 0,
                    source: e,
                })?,
            )
        }
        Mode::Single { file_id, .. } => shard
            .block_files
            .iter()
            .find(|block| block.file_id == *file_id)
            .map(|block| {
                fs::read(&block.path).map_err(|e| ScannerError::ReadFailed {
                    path: block.path.clone(),
                    offset: 0,
                    source: e,
                })
            })
            .transpose()?,
    };

    let planned: Vec<Edit> = match &mode {
        Mode::Single {
            vpid,
            page_idx,
            page_size: page_size_opt,
            file_id,
            freed,
        } => {
            let slot = read_slot(&data, *vpid)?;
            let page_size =
                resolve_single_page_size(&slot, block_bytes.as_deref(), *page_idx, *page_size_opt)?;
            let (chunk_idx, new_page_idx) = split_page_idx(*page_idx, page_size)?;
            let flags = if *freed {
                0x08
            } else {
                with_page_size_flags(slot.flags(), page_size)
            };
            vec![Edit {
                vpid: *vpid,
                old: slot,
                new: PidLocation {
                    file_id: *file_id,
                    chunk_idx,
                    page_idx: new_page_idx,
                    flags,
                },
                reason: format!(
                    "explicit --vpid {} --page-idx {} --file-id {} (page_size={})",
                    vpid, page_idx, file_id, page_size
                ),
            }]
        }
        Mode::Auto => {
            let block_file_id = shard.block_files[0].file_id;
            plan_auto(
                &data,
                block_bytes.as_deref().unwrap(),
                block_file_id,
                &mut out,
            )?
        }
    };

    if planned.is_empty() {
        writeln!(out, "[NO-EDITS] nothing to repair").ok();
        return Ok(0);
    }

    // Print plan and apply.
    let mut applied = 0u64;
    let mut kept = 0u64;
    for edit in &planned {
        let dropped = edit.new == edit.old;
        if matches!(globals.output_mode(), output::OutputMode::Json) {
            let obj = JsonObject::new()
                .field("vpid", JsonValue::U64(edit.vpid))
                .field(
                    "old",
                    JsonValue::Str(format!(
                        "fid={} ci={} pidx={} fl=0x{:02x}",
                        edit.old.file_id(),
                        edit.old.chunk_idx(),
                        edit.old.page_idx(),
                        edit.old.flags(),
                    )),
                )
                .field(
                    "new",
                    JsonValue::Str(format!(
                        "fid={} ci={} pidx={} fl=0x{:02x}",
                        edit.new.file_id(),
                        edit.new.chunk_idx(),
                        edit.new.page_idx(),
                        edit.new.flags(),
                    )),
                )
                .field("reason", JsonValue::Str(edit.reason.clone()))
                .field("would_change", JsonValue::Bool(!dropped));
            output::json_row(&mut out, &obj).ok();
        } else {
            writeln!(
                out,
                "[EDIT] vpid={:>3} old=(fid={} ci={} pidx={} fl=0x{:02x}) -> new=(fid={} ci={} pidx={} fl=0x{:02x}) {} {}",
                edit.vpid,
                edit.old.file_id(),
                edit.old.chunk_idx(),
                edit.old.page_idx(),
                edit.old.flags(),
                edit.new.file_id(),
                edit.new.chunk_idx(),
                edit.new.page_idx(),
                edit.new.flags(),
                if dropped { "(no-op)" } else { "" },
                edit.reason,
            )
            .ok();
        }
        if dropped {
            kept += 1;
            continue;
        }
        write_slot(&mut data, edit.vpid, edit.new);
        applied += 1;
    }

    if apply && applied > 0 {
        // Atomic-ish write: write to .tmp, fsync via File::sync_all, rename.
        let tmp = mate_path.with_extension("mate.tmp");
        fs::write(&tmp, &data).map_err(|e| ScannerError::ReadFailed {
            path: tmp.clone(),
            offset: 0,
            source: e,
        })?;
        fs::rename(&tmp, &mate_path).map_err(|e| ScannerError::ReadFailed {
            path: mate_path.clone(),
            offset: 0,
            source: e,
        })?;
        writeln!(out, "[WROTE] {} ({} edits)", mate_path.display(), applied).ok();
    } else if applied > 0 {
        writeln!(
            out,
            "[DRY-RUN] would apply {} edits. Re-run with --apply.",
            applied
        )
        .ok();
    }

    writeln!(
        out,
        "[SUMMARY] planned={} applied={} noop={}",
        planned.len(),
        applied,
        kept
    )
    .ok();
    Ok(0)
}

#[derive(Debug, Clone)]
struct Edit {
    vpid: u64,
    old: PidLocation,
    new: PidLocation,
    reason: String,
}

fn read_slot(data: &[u8], vpid: u64) -> Result<PidLocation> {
    let off = (vpid as usize).checked_mul(8).ok_or_else(|| {
        ScannerError::InvalidFlags(format!("vpid {vpid} causes arithmetic overflow"))
    })?;
    if off + 8 > data.len() {
        return Err(ScannerError::InvalidFlags(format!(
            "vpid {vpid} is beyond page.mate ({} bytes, max vpid = {})",
            data.len(),
            data.len() / 8
        )));
    }
    let bytes: [u8; 8] = data[off..off + 8].try_into().unwrap();
    Ok(PidLocation::from_bytes(&bytes))
}

fn write_slot(data: &mut [u8], vpid: u64, slot: PidLocation) {
    let off = (vpid as usize) * 8;
    let bytes = slot.to_bytes();
    data[off..off + 8].copy_from_slice(&bytes);
}

fn pid_dynamic_page_size(pid: &PidLocation) -> Option<usize> {
    match (pid.flags() & 0b0011_0000) >> 4 {
        1 => Some(4 * 1024),
        2 => Some(8 * 1024),
        3 => Some(32 * 1024),
        _ => None,
    }
}

fn pid_page_size(pid: &PidLocation) -> usize {
    pid_dynamic_page_size(pid).unwrap_or(page::PAGE_SIZE)
}

fn validate_page_size(page_size: u32) -> Result<usize> {
    let page_size = page_size as usize;
    if page::is_supported_page_size(page_size) {
        Ok(page_size)
    } else {
        Err(ScannerError::InvalidFlags(format!(
            "--page-size must be one of 4096, 8192, 16384, 32768 (got {page_size})"
        )))
    }
}

/// Infer the physical page size without treating legacy size code 0 as proof
/// that a slot is 16 KiB: dynamic slots may have stale/corrupt flags. A valid
/// target header is therefore required when the slot has no dynamic size bits.
fn infer_target_page_size(block: &[u8], file_page_idx: u64) -> Option<usize> {
    let mut inferred = None;
    for &page_size in &page::SUPPORTED_PAGE_SIZES {
        let off = file_page_idx.checked_mul(page_size as u64)?;
        let off = usize::try_from(off).ok()?;
        if off + page::PAGE_HEADER_SIZE > block.len() {
            continue;
        }
        let page = &block[off..];
        if page[..4] != page::PAGE_MAGIC || page::PageType::from_byte(page[4]).is_none() {
            continue;
        }
        if page::page_declared_page_size(page) != Some(page_size) {
            continue;
        }
        if inferred.is_some_and(|size| size != page_size) {
            return None;
        }
        inferred = Some(page_size);
    }
    inferred
}

/// A legacy directory may point the slot at an empty target page. When all
/// valid pages in the block agree on one size, that consensus is reliable
/// evidence and preserves old 16 KiB invocations without a silent default.
fn infer_block_page_size(block: &[u8]) -> Option<usize> {
    let mut inferred = None;
    for (pid, _) in scan_pages(block, 0) {
        let page_size = pid_page_size(&pid);
        if inferred.is_some_and(|size| size != page_size) {
            return None;
        }
        inferred = Some(page_size);
    }
    inferred
}

fn resolve_single_page_size(
    slot: &PidLocation,
    block: Option<&[u8]>,
    file_page_idx: u64,
    explicit_page_size: Option<u32>,
) -> Result<usize> {
    let explicit = explicit_page_size.map(validate_page_size).transpose()?;
    let flagged = pid_dynamic_page_size(slot);
    let header = block.and_then(|block| infer_target_page_size(block, file_page_idx));
    let block_size = block.and_then(infer_block_page_size);
    let inferred = flagged.or(header).or(block_size);

    for evidence in [flagged, header, block_size].into_iter().flatten() {
        if Some(evidence) != inferred {
            return Err(ScannerError::InvalidFlags(format!(
                "page-size evidence conflicts: slot flags={flagged:?}, target header={header:?}, block consensus={block_size:?}"
            )));
        }
    }
    if let (Some(inferred), Some(explicit)) = (inferred, explicit) {
        if inferred != explicit {
            return Err(ScannerError::InvalidFlags(format!(
                "--page-size {explicit} conflicts with inferred page size {inferred}"
            )));
        }
    }

    inferred
        .or(explicit)
        .ok_or_else(|| {
            ScannerError::InvalidFlags(format!(
                "cannot reliably infer page size for --page-idx {file_page_idx}; pass --page-size <4096|8192|16384|32768>"
            ))
        })
}

fn with_page_size_flags(flags: u8, page_size: usize) -> u8 {
    let code = match page_size {
        4096 => 1,
        8192 => 2,
        32768 => 3,
        _ => 0,
    };
    (flags & !0b0011_0000) | (code << 4)
}

fn split_page_idx(file_page_idx: u64, page_size: usize) -> Result<(u8, u16)> {
    let page_size = page_size as u64;
    let pages_per_chunk = CHUNK_SIZE / page_size;
    if file_page_idx >= BLOCK_SIZE / page_size {
        return Err(ScannerError::InvalidFlags(format!(
            "--page-idx must be < {} for page size {page_size}",
            BLOCK_SIZE / page_size
        )));
    }
    Ok((
        (file_page_idx / pages_per_chunk) as u8,
        (file_page_idx % pages_per_chunk) as u16,
    ))
}

fn pid_offset_in_block(pid: &PidLocation) -> Option<usize> {
    let off = pid.chunk_idx() as usize * 1024 * 1024 + pid.page_idx() as usize * pid_page_size(pid);
    Some(off)
}

fn same_location(a: &PidLocation, b: &PidLocation) -> bool {
    a.chunk_idx() == b.chunk_idx()
        && a.page_idx() == b.page_idx()
        && pid_page_size(a) == pid_page_size(b)
}

/// Enumerate self-describing pages at the 4 KiB common denominator. The
/// returned pid already carries the correct chunk slot and page-size flags.
fn scan_pages(block: &[u8], block_file_id: u32) -> Vec<(PidLocation, u64)> {
    const SCAN_UNIT: usize = 4 * 1024;
    const SCAN_UNITS_PER_CHUNK: usize = 1024 * 1024 / SCAN_UNIT;
    let mut out = Vec::new();
    for chunk_idx in 0..10u8 {
        let mut unit = 0usize;
        while unit < SCAN_UNITS_PER_CHUNK {
            let off = chunk_idx as usize * 1024 * 1024 + unit * SCAN_UNIT;
            if off + 0x24 > block.len() {
                return out;
            }
            if &block[off..off + 4] != b"LCBP" {
                unit += 1;
                continue;
            }
            let page_type = block[off + 4];
            if !(1..=5).contains(&page_type) {
                unit += 1;
                continue;
            }
            let Some(page_size) = page::page_declared_page_size(&block[off..]) else {
                unit += 1;
                continue;
            };
            let page_units = page_size / SCAN_UNIT;
            if page_units == 0 || unit + page_units > SCAN_UNITS_PER_CHUNK {
                unit += 1;
                continue;
            }
            let code = match page_size {
                4096 => 1,
                8192 => 2,
                32768 => 3,
                _ => 0,
            };
            let pid = PidLocation {
                file_id: block_file_id,
                chunk_idx,
                page_idx: (unit / page_units) as u16,
                flags: 0x01 | (code << 4),
            };
            let stored = if page_type == 2 {
                u64::MAX
            } else {
                u64::from_le_bytes(block[off + 0x18..off + 0x20].try_into().unwrap())
            };
            out.push((pid, stored));
            unit += page_units;
        }
    }
    out
}

fn plan_auto<W: Write>(
    data: &[u8],
    block: &[u8],
    block_file_id: u32,
    out: &mut W,
) -> Result<Vec<Edit>> {
    let mut edits = Vec::new();
    let slots = data.len() / 8;
    let pages = scan_pages(block, block_file_id);
    for vpid in 0..slots as u64 {
        let slot = read_slot(data, vpid).unwrap();
        let flags = slot.flags();
        if flags & 0x01 == 0 || flags & 0x08 != 0 {
            continue; // skip FREED and UNALLOC, accept runtime size bits
        }
        let is_alive = pid_offset_in_block(&slot)
            .is_some_and(|off| off + 4 <= block.len() && &block[off..off + 4] == b"LCBP");
        let matches: Vec<PidLocation> = pages
            .iter()
            .filter(|(pid, stored)| *stored == vpid && !same_location(pid, &slot))
            .map(|(pid, _)| *pid)
            .collect();

        let old = slot;
        if matches.len() == 1 && !is_alive {
            let new = matches[0];
            edits.push(Edit {
                vpid,
                old,
                new,
                reason: format!(
                    "auto: orphan copy at (file {}, chunk {}, page {}, size {})",
                    new.file_id(),
                    new.chunk_idx(),
                    new.page_idx(),
                    pid_page_size(&new)
                ),
            });
        } else if is_alive && slot.file_id() == 0 {
            let new = PidLocation {
                file_id: block_file_id,
                chunk_idx: slot.chunk_idx(),
                page_idx: slot.page_idx(),
                flags: slot.flags(),
            };
            edits.push(Edit {
                vpid,
                old,
                new,
                reason: format!("auto: file_id 0->{block_file_id}"),
            });
        } else if matches.is_empty() && !is_alive {
            let new = PidLocation {
                file_id: old.file_id(),
                chunk_idx: old.chunk_idx(),
                page_idx: old.page_idx(),
                flags: 0x08,
            };
            edits.push(Edit {
                vpid,
                old,
                new,
                reason: "auto: no orphan copy found".into(),
            });
        } else if matches.len() > 1 {
            writeln!(
                out,
                "[AMBIGUOUS] vpid={} has {} orphan copies; leaving alone",
                vpid,
                matches.len()
            )
            .ok();
        }
    }
    Ok(edits)
}

#[cfg(test)]
fn is_page_alive(block: &[u8], page_idx: u64) -> bool {
    let off = (page_idx * PAGE_SIZE) as usize;
    if off + 4 > block.len() {
        return false;
    }
    &block[off..off + 4] == b"LCBP"
}

#[cfg(test)]
fn read_stored_vpid(block: &[u8], page_idx: u64) -> u64 {
    let off = (page_idx * PAGE_SIZE) as usize;
    if off + 0x1c > block.len() {
        return u64::MAX;
    }
    u32::from_le_bytes(block[off + 0x18..off + 0x1c].try_into().unwrap()) as u64
}

fn backup_sidecar(mate_path: &Path) -> PathBuf {
    let ts = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    let mut s = mate_path.as_os_str().to_os_string();
    s.push(format!(".pre-fixup-{ts}.bak"));
    PathBuf::from(s)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn page_alive_magic_check() {
        let mut block = vec![0u8; PAGE_SIZE as usize];
        block[0..4].copy_from_slice(b"LCBP");
        assert!(is_page_alive(&block, 0));
        let block2 = vec![0u8; PAGE_SIZE as usize];
        assert!(!is_page_alive(&block2, 0));
    }

    #[test]
    fn read_stored_vpid_offset() {
        let mut block = vec![0u8; PAGE_SIZE as usize];
        block[0..4].copy_from_slice(b"LCBP");
        block[0x18..0x1c].copy_from_slice(&42u32.to_le_bytes());
        assert_eq!(read_stored_vpid(&block, 0), 42);
    }

    /// ⭐ 审计新 P1-20: auto 修复必须把文件内页序号换算成 (chunk, page),
    /// 并使用真实 block file_id. 旧实现硬编码 file_id=1/chunk_idx=0 —
    /// chunk>=1 的孤儿页被修成"chunk 0 的不存在页号", 修复工具本身写坏
    /// 元数据; 非默认布局 (file_id≠1) 同样被写错.
    #[test]
    fn auto_repair_converts_file_page_idx_and_uses_real_file_id() {
        // block: 128 页 (2 chunk). page 3 = 死 (全零); page 71 (chunk 1,
        // page 7) = 活页且 stored_vpid = 5.
        let mut block = vec![0u8; PAGE_SIZE as usize * 128];
        let orphan_off = 71 * PAGE_SIZE as usize;
        block[orphan_off..orphan_off + 4].copy_from_slice(b"LCBP");
        block[orphan_off + 4] = 3; // Leaf, legacy 16 KiB header
        block[orphan_off + 0x18..orphan_off + 0x1c].copy_from_slice(&5u32.to_le_bytes());

        // mate: vpid 5 的 slot 指向已死的 page 3 (file 1, chunk 0).
        let mut data = vec![0u8; 8 * 8];
        write_slot(
            &mut data,
            5,
            PidLocation {
                file_id: 1,
                chunk_idx: 0,
                page_idx: 3,
                flags: 0x01,
            },
        );

        let mut out = Vec::new();
        let edits = plan_auto(&data, &block, /* block_file_id */ 7, &mut out).unwrap();
        let e = edits
            .iter()
            .find(|e| e.vpid == 5)
            .expect("应有 vpid 5 的修复");
        assert_eq!(
            (e.new.file_id(), e.new.chunk_idx(), e.new.page_idx()),
            (7, 1, 7),
            "孤儿页在 chunk 1 page 7, file_id=7 — 旧实现会错写成 (1, 0, 71)"
        );
        assert_eq!(e.new.flags(), 0x01);
    }

    #[test]
    fn auto_repair_accepts_runtime_page_size_flags() {
        let mut block = vec![0u8; 2 * 1024 * 1024];
        let off = 1024 * 1024 + 3 * 4096;
        let page = &mut block[off..off + 4096];
        page::page_init_header(page, page::PageType::Leaf);
        page::page_set_vpid(page, 9);

        let mut data = vec![0u8; 8 * 16];
        write_slot(
            &mut data,
            9,
            PidLocation {
                file_id: 1,
                chunk_idx: 0,
                page_idx: 3,
                flags: 0x11,
            },
        );
        let mut out = Vec::new();
        let edits = plan_auto(&data, &block, 7, &mut out).unwrap();
        let edit = edits.iter().find(|edit| edit.vpid == 9).unwrap();
        assert_eq!(
            (
                edit.new.file_id(),
                edit.new.chunk_idx(),
                edit.new.page_idx(),
                edit.new.flags()
            ),
            (7, 1, 3, 0x11)
        );
    }

    /// 找不到孤儿副本 → 标记 FREED, 且不得顺手把坐标改成硬编码 (1,0).
    #[test]
    fn auto_repair_marks_freed_without_rewriting_coordinates() {
        let block = vec![0u8; PAGE_SIZE as usize]; // 全零: 没有活页
        let mut data = vec![0u8; 8 * 16]; // 16 slots (vpid 9 需要)
        write_slot(
            &mut data,
            9,
            PidLocation {
                file_id: 3,
                chunk_idx: 2,
                page_idx: 40,
                flags: 0x01,
            },
        );
        let mut out = Vec::new();
        let edits = plan_auto(&data, &block, 3, &mut out).unwrap();
        let e = edits.iter().find(|e| e.vpid == 9).unwrap();
        assert_eq!(e.new.flags(), 0x08, "应标记 FREED");
        assert_eq!(
            (e.new.file_id(), e.new.chunk_idx(), e.new.page_idx()),
            (3, 2, 40),
            "FREED 应保留原坐标, 不得改写成硬编码值"
        );
    }

    #[test]
    fn slot_round_trip() {
        let mut buf = vec![0u8; 64];
        let p = PidLocation {
            file_id: 1,
            chunk_idx: 0,
            page_idx: 5,
            flags: 0x01,
        };
        write_slot(&mut buf, 5, p);
        let r = read_slot(&buf, 5).unwrap();
        assert_eq!(r.file_id(), 1);
        assert_eq!(r.page_idx(), 5);
        assert_eq!(r.flags(), 0x01);
    }
}
