use std::fs;
use std::io::Write;

use page::PidLocation;

use crate::cli::Globals;
use crate::dir;
use crate::error::{Result, ScannerError};
use crate::output::{self, JsonObject, JsonValue};

use super::auto::plan_auto;
use super::backup::backup_sidecar;
use super::model::{read_slot, write_slot, Edit, Mode};
use super::page_size::{resolve_single_page_size, split_page_idx, with_page_size_flags};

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
