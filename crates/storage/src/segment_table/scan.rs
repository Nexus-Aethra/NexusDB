use std::ops::ControlFlow;

use page::{ItemKind, PAGE_HEADER_SIZE, Vpid, decode_item, page_free_off};

use crate::btree::{btree_collect_leaves, btree_delete, btree_scan_from};
use crate::handle_table::{HANDLE_ALIVE, HANDLE_TOMBSTONE};
use crate::pager::Pager;
use crate::segment_store::RecordLoc;

use super::types::{SegmentBackend, SegmentError, VECTOR_REF_VALUE_LEN, parse_data_id};

/// Bounded two-phase prefix/range scan.
///
/// Stage 1 collects `(key, data_id)` in batches of `batch_size` from the
/// B+Tree; stage 2 resolves handles, reads values in physical
/// `(segment_id, offset)` order, then invokes the synchronous callback in
/// the original B+Tree order. Supports early `Break`.
#[allow(clippy::too_many_arguments)]
pub async fn seg_table_scan<F>(
    pager: &mut Pager,
    root: Vpid,
    backend: &mut SegmentBackend,
    start: &[u8],
    prefix: &[u8],
    include_values: bool,
    batch_size: usize,
    f: &mut F,
) -> Result<(), SegmentError>
where
    F: FnMut(&[u8], &[u8]) -> ControlFlow<()>,
{
    let batch_size = batch_size.max(1);
    let mut cur_start: Vec<u8> = start.to_vec();
    let mut skip_first = false;
    loop {
        let mut batch: Vec<(Vec<u8>, u64)> = Vec::new();
        let mut skipped = false;
        btree_scan_from(pager, root, &cur_start, prefix, &mut |k, v| {
            if skip_first && !skipped && k == cur_start.as_slice() {
                skipped = true;
                return ControlFlow::Continue(());
            }
            if v.len() == VECTOR_REF_VALUE_LEN {
                return ControlFlow::Continue(());
            }
            let id = match parse_data_id(v) {
                Ok(id) => id,
                Err(_) => return ControlFlow::Break(()),
            };
            batch.push((k.to_vec(), id));
            if batch.len() >= batch_size {
                ControlFlow::Break(())
            } else {
                ControlFlow::Continue(())
            }
        })
        .await?;
        if batch.is_empty() {
            break;
        }
        // If btree_scan returned a full batch there may be more; we always
        // probe again from the last key (skipping it) unless the batch was
        // short (which means the scan naturally ended).
        let exhausted = batch.len() < batch_size;
        let last_key = batch.last().unwrap().0.clone();
        let mut resolved: Vec<(Vec<u8>, u64, RecordLoc)> = Vec::with_capacity(batch.len());
        for (key, data_id) in batch {
            let Some(entry) = backend.handles.lookup(data_id)? else {
                continue;
            };
            if entry.flags() != HANDLE_ALIVE {
                continue;
            }
            resolved.push((key, data_id, entry.loc()));
        }

        let mut values: Vec<std::result::Result<Option<Vec<u8>>, SegmentError>> = Vec::new();
        if include_values {
            values.resize_with(resolved.len(), || Ok(None));
            let mut physical_order: Vec<usize> = (0..resolved.len()).collect();
            physical_order.sort_unstable_by_key(|&index| {
                let loc = resolved[index].2;
                (loc.segment_id, loc.offset)
            });
            for index in physical_order {
                values[index] = backend
                    .segments
                    .read_kind_value(resolved[index].2)
                    .map_err(SegmentError::from);
            }
        }

        for (index, (key, _, _)) in resolved.iter().enumerate() {
            let value = if include_values {
                match std::mem::replace(&mut values[index], Ok(None)) {
                    Ok(Some(value)) => value,
                    Ok(None) => continue,
                    Err(err) => return Err(err),
                }
            } else {
                Vec::new()
            };
            if let ControlFlow::Break(()) = f(key, &value) {
                return Ok(());
            }
        }
        if exhausted {
            break;
        }
        cur_start = last_key;
        skip_first = true;
    }
    Ok(())
}

/// Purge tombstone keys: delete their B+Tree index entries and return
/// the handles that may be freed after the index deletion is durable.
pub async fn purge_tombstones(
    pager: &mut Pager,
    root: Vpid,
    backend: &mut SegmentBackend,
) -> Result<Vec<u64>, SegmentError> {
    let mut all: Vec<(Vec<u8>, u64)> = Vec::new();
    btree_scan_from(pager, root, b"", b"", &mut |k, v| {
        if let Ok(id) = parse_data_id(v) {
            all.push((k.to_vec(), id));
        }
        ControlFlow::Continue(())
    })
    .await?;
    let mut handles_to_free = Vec::new();
    for (key, data_id) in all {
        let is_tombstone = matches!(
            backend.handles.lookup(data_id)?,
            Some(e) if e.flags() == HANDLE_TOMBSTONE
        );
        if !is_tombstone {
            continue;
        }
        if btree_delete(pager, root, &key).await? {
            handles_to_free.push(data_id);
        }
    }
    Ok(handles_to_free)
}

/// Release all handles referenced by a table's index tree (used by drop_table).
pub async fn drop_segment_table_cleanup(
    pager: &mut Pager,
    root: Vpid,
    backend: &mut SegmentBackend,
) -> Result<usize, SegmentError> {
    let leaves = btree_collect_leaves(pager, root).await?;
    let mut freed = 0usize;
    for leaf_vpid in leaves {
        let page = pager.read(leaf_vpid).await?;
        let free_off = page_free_off(&page[..]) as usize;
        let mut off = PAGE_HEADER_SIZE;
        let mut prev_key: Vec<u8> = Vec::new();
        let mut i = 0;
        while off < free_off {
            let Ok((item, n)) = decode_item(&page[..], off, ItemKind::Leaf) else {
                break;
            };
            let Ok(full) = item.full_key(&prev_key) else {
                break;
            };
            if i > 0 && !full.is_empty() && item.value.len() == 8 {
                let id = u64::from_le_bytes(item.value.try_into().unwrap());
                if backend.handles.free(id)? {
                    freed += 1;
                }
            }
            prev_key = full;
            off += n;
            i += 1;
        }
    }
    Ok(freed)
}
