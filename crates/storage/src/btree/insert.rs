use page::{
    Vpid, internal_insert, internal_new_sized, internal_split, leaf_insert, leaf_new_sized,
    leaf_split,
};

use crate::pager::Pager;

use super::query::btree_lookup;
use super::travel::travel_to_leaf;
use super::types::{BTreeError, TravelPath};

// =====================================================================
// btree_insert: 单 key 插入, 自动 split 传播
// =====================================================================

/// 插入 (key, value) 到 root_vpid 指向的 BTree.
///
/// 返回:
/// - `Ok(None)`: 插入成功, root 没变
/// - `Ok(Some(new_root_vpid))`: root split 了, 树高 +1, caller 应更新 root_vpid 引用
/// - `Err(_)`: 错误
///
/// **整体流程** (单 PageWriteBatch 提交):
/// 1. travel 到 leaf
/// 2. 调 leaf_insert 尝试插入
/// 3. 成功 → add leaf 到 batch, submit, return None
/// 4. PageFull → 走 propagate_split_up (失效 LeafCache)
///
/// **LeafCache 安全性**: split 时 invalidate_root 失效 cache.
///
/// **注**: btree_insert 不查 LeafCache — 随机 key 模式下 cache 命中率低,
/// 每次 insert 多一次 HashMap+BTreeMap 查询是纯开销 (实测 -21%).
/// 写路径的 cache 收益仅在"读后写同 key"场景, 由 table_put 走 travel_to_leaf_ro
/// 直接定位 leaf 实现 (不依赖 LeafCache).
pub async fn btree_insert(
    pager: &mut Pager,
    root_vpid: Vpid,
    key: &[u8],
    value: &[u8],
) -> Result<Option<Vpid>, BTreeError> {
    // 1. travel 到 leaf
    let (leaf_vpid, mut path) = travel_to_leaf(pager, root_vpid, key).await?;

    // 2. 读 leaf 字节, 尝试 insert
    let leaf_bytes = pager.read(leaf_vpid).await?;
    btree_insert_from_leaf(
        pager, root_vpid, key, value, leaf_vpid, leaf_bytes, &mut path, false,
    )
    .await
}

/// WAL/segment replay variant: split propagation may update an already
/// persisted separator instead of failing with a duplicate-key error.
pub async fn btree_insert_replay(
    pager: &mut Pager,
    root_vpid: Vpid,
    key: &[u8],
    value: &[u8],
) -> Result<Option<Vpid>, BTreeError> {
    let (leaf_vpid, mut path) = travel_to_leaf(pager, root_vpid, key).await?;
    let leaf_bytes = pager.read(leaf_vpid).await?;
    btree_insert_from_leaf(
        pager, root_vpid, key, value, leaf_vpid, leaf_bytes, &mut path, true,
    )
    .await
}

/// Insert a new key using a leaf and split path returned by
/// [`travel_to_leaf_with_path`].  This is the fresh-write fast path used by
/// `table_put`: it avoids the former second root-to-leaf traversal.
#[allow(clippy::too_many_arguments)]
pub async fn btree_insert_from_leaf(
    pager: &mut Pager,
    root_vpid: Vpid,
    key: &[u8],
    value: &[u8],
    leaf_vpid: Vpid,
    mut leaf_bytes: crate::page_pool::PageBuf,
    path: &mut TravelPath,
    idempotent_split: bool,
) -> Result<Option<Vpid>, BTreeError> {
    let insert_result = leaf_insert(&mut leaf_bytes, key, value);

    let mut batch = pager.new_write_batch();
    match insert_result {
        Ok(()) => {
            // 3. 成功: 写回 leaf
            batch.add(leaf_vpid, leaf_bytes);
            batch.submit(pager).await?;
            Ok(None)
        }
        Err(page::PageError::PageFull) => {
            // 4. PageFull: 走 split 传播
            // ⭐ 失效 LeafCache: split 会改变 leaf 覆盖区间, 防止 stale guide.
            pager.leaf_cache().invalidate_root(root_vpid);
            let orig_key_count = page::page_key_count(&leaf_bytes[..]);
            let page_size = leaf_bytes.len();
            let mut right_bytes = leaf_new_sized(page_size);
            let split_key = leaf_split(&mut leaf_bytes, &mut right_bytes)?;
            // 4a. 把触发的 key 插入到正确的 half:
            //     - key > split_key → 进 right (split_key 是 right 首 key)
            //     - key <= split_key → 进 left (split 后 left 有空间)
            //
            //     ⭐ 修复 (2026-07-25): 之前假设触发 key 一定 > split_key,
            //     对非顺序插入不成立 (e.g. "v..." 夹在 "t..." 和 "warmup..." 之间,
            //     split_key 可能是 "warmup...", 此时 key < split_key).
            if key > split_key.as_slice() {
                page::leaf_insert(&mut right_bytes, key, value)?;
            } else {
                page::leaf_insert(&mut leaf_bytes, key, value)?;
            }
            // ⭐ DIAG: split 后 key 守恒校验
            if crate::chunk_writer::diag_enabled() {
                let left_count = page::page_key_count(&leaf_bytes[..]);
                let right_count = page::page_key_count(&right_bytes[..]);
                let total_after = left_count as u32 + right_count as u32;
                let expected = orig_key_count as u32 + 1; // +1 for the triggering key
                if total_after != expected {
                    eprintln!(
                        "[DIAG-SPLIT-LEAK] key count mismatch! before={orig_key_count} \
                         after={total_after} (left={left_count} right={right_count}) \
                         expected={expected} split_key={split_key:?}"
                    );
                }
            }

            // 4b. 创建 right vpid (含触发的 key)
            let right_vpid = pager
                .create(crate::page_pool::PageBuf::from_vec(right_bytes))
                .await?;

            // 4c. add left 写回 (right 已通过 create 持久化, 不能再 add 同一 vpid)
            batch.add(leaf_vpid, leaf_bytes);

            // 4d. propagate split up: 处理 parent insert (split_key, right_vpid)
            //     old_root_vpid 用来 root split 时作为新 root 的 first_child
            let new_root = propagate_split_up(
                pager,
                path,
                root_vpid,
                &split_key,
                right_vpid,
                page_size,
                &mut batch,
                idempotent_split,
            )
            .await?;
            batch.submit(pager).await?;
            // ⭐ DIAG: split 后回查验证 — 确认 split_key 从根可达
            if crate::chunk_writer::diag_enabled() {
                let check_root = new_root.unwrap_or(root_vpid);
                match btree_lookup(pager, check_root, &split_key).await {
                    Ok(Some(_)) => {} // OK
                    Ok(None) => {
                        eprintln!(
                            "[DIAG-SPLIT-LOST] split_key={split_key:?} NOT reachable after split! \
                             root={check_root} leaf={leaf_vpid} right={right_vpid}"
                        );
                    }
                    Err(e) => {
                        eprintln!(
                            "[DIAG-SPLIT-ERR] split_key={split_key:?} lookup error: {e} \
                             root={check_root} leaf={leaf_vpid} right={right_vpid}"
                        );
                    }
                }
            }
            Ok(new_root)
        }
        Err(e) => Err(BTreeError::Page(e)),
    }
}

// =====================================================================
// propagate_split_up: 沿 travel_path 向上传播 split
// =====================================================================

/// 把 (split_key, new_right_vpid) 沿 path 向上传播.
///
/// **逻辑**:
/// - 从 path 顶部 (leaf parent) 开始
/// - 读 parent page → 尝试 `internal_insert(split_key, new_right_vpid)`
/// - 成功 → 写回 parent (add 到 batch), 返回 `Ok(None)`
/// - `PageFull` → `internal_split` → 创建 new_right_vpid (via `pager.create`)
///   - 新的 split_key = `internal_split` 返回的 key
///   - 继续向上一层
/// - path 走完 (全 split) → 创建新 root (root split, 通过 `pager.create`)
///
/// **所有 left page 写回累积在 caller 传入的 `batch` 中**, caller 一次 submit.
/// right page 通过 `pager.create` 持久化, 不走 batch. 原子性靠 caller submit 触发.
///
/// **前置条件**: 调用前 batch 已 add 了原始 leaf 的 left 写回 (split 后的 left).
///
/// **参数**:
/// - `old_root_vpid`: 原始 root, 供 root split 时用作 first_child
#[allow(clippy::too_many_arguments)]
async fn propagate_split_up(
    pager: &mut Pager,
    path: &mut TravelPath,
    old_root_vpid: Vpid,
    split_key: &[u8],
    new_right_vpid: Vpid,
    page_size: usize,
    batch: &mut crate::pager::PageWriteBatch,
    idempotent_split: bool,
) -> Result<Option<Vpid>, BTreeError> {
    let mut current_split_key = split_key.to_vec();
    let mut current_right_vpid = new_right_vpid;

    // 从 leaf parent 开始向上
    while let Some(step) = path.stack.pop() {
        let parent_vpid = step.internal_vpid;
        let mut parent_bytes = pager.read(parent_vpid).await?;
        // 尝试 insert (current_split_key, current_right_vpid) 到 parent。
        // WAL 重放允许 separator 已存在时更新 child，正常写入仍严格拒绝重复。
        let insert_result = if idempotent_split {
            page::internal_insert_or_update(
                &mut parent_bytes,
                &current_split_key,
                current_right_vpid,
            )
        } else {
            internal_insert(&mut parent_bytes, &current_split_key, current_right_vpid)
        };
        match insert_result {
            Ok(()) => {
                // 成功: 写回 parent, 返回
                batch.add(parent_vpid, parent_bytes);
                return Ok(None);
            }
            Err(page::PageError::PageFull) => {
                // parent 也满: 继续 split
                let mut parent_right = internal_new_sized(parent_bytes.len());
                let new_split_key = internal_split(&mut parent_bytes, &mut parent_right)?;
                // ⭐ 关键修复: split 后, (current_split_key, current_right_vpid) 需插入到
                // 正确的 half. current_split_key 来自子层 split (key 介于子层原页 max 和
                // 子层 right 第一个之间). 父层 split 把 mid item 移到 parent_right (作为 first),
                // 因此:
                //   - 如果 current_split_key >= new_split_key: 进 parent_right (子层 right
                //     的 key 范围 >= parent_split 的 mid, 所以 parent_right 是 right 的 right)
                //   - 如果 current_split_key < new_split_key: 进 parent (left), 因为子层 right
                //     的 key 范围 < parent_split 的 mid, 与 left half 重叠.
                //
                // 之前代码无条件 insert 到 parent_right, 在 current_split_key < new_split_key
                // 时会错位 (lookup 路由到 parent_right 找不到).
                if current_split_key.as_slice() >= new_split_key.as_slice() {
                    if idempotent_split {
                        page::internal_insert_or_update(
                            &mut parent_right,
                            &current_split_key,
                            current_right_vpid,
                        )?;
                    } else {
                        page::internal_insert(
                            &mut parent_right,
                            &current_split_key,
                            current_right_vpid,
                        )?;
                    }
                } else if idempotent_split {
                    page::internal_insert_or_update(
                        &mut parent_bytes,
                        &current_split_key,
                        current_right_vpid,
                    )?;
                } else {
                    page::internal_insert(
                        &mut parent_bytes,
                        &current_split_key,
                        current_right_vpid,
                    )?;
                }

                let new_parent_right_vpid = pager
                    .create(crate::page_pool::PageBuf::from_vec(parent_right))
                    .await?;

                // 写回 parent (left, 已 add 触发的 current_split_key)
                batch.add(parent_vpid, parent_bytes);

                // 准备向上传播
                current_split_key = new_split_key;
                current_right_vpid = new_parent_right_vpid;
                // 继续 while loop, 处理 path 的上一层
            }
            Err(e) => {
                return Err(BTreeError::Page(e));
            }
        }
    }

    // path 走完了: 说明 root 也 split 了, 需要新 root
    // - 如果 path 原本非空: current_right_vpid 是"新分裂出的 right page",
    //   old_root_vpid 是最上层 internal 的 left (也已经被 batch 写回)
    // - 如果 path 原本就空: root = leaf 情况, old_root_vpid = 原始 leaf (= root)
    //
    // 两种情况都走 create_new_root(old_root_vpid, current_split_key, current_right_vpid)
    let new_root = create_new_root(
        pager,
        old_root_vpid,
        current_split_key,
        current_right_vpid,
        page_size,
    )
    .await?;
    Ok(Some(new_root))
}

/// 创建新 root (root split 时的兜底).
///
/// 新 root 是 internal page, first_child = old_root_vpid (即 batch 中已 add 的
/// left 写回的那个 page), 然后 insert (sep_key, right_child_vpid).
///
/// 流程:
/// 1. 调 `internal_new()` 创建空 internal page
/// 2. 设置 first_child = old_root_vpid (通过 page_vpid header field)
/// 3. 调 `internal_insert(root, sep_key, right_child_vpid)`
/// 4. 通过 `Pager::create` 分配新 vpid 并持久化
///
/// **不走 batch**: `Pager::create` 已持久化, caller submit 时不再重复 add.
async fn create_new_root(
    pager: &mut Pager,
    old_root_vpid: Vpid,
    sep_key: Vec<u8>,
    right_child_vpid: Vpid,
    page_size: usize,
) -> Result<Vpid, BTreeError> {
    use page::page_set_vpid;

    let mut new_root_bytes = internal_new_sized(page_size);
    // first_child 通过 page header vpid 字段记录 (page crate 设计)
    page_set_vpid(&mut new_root_bytes, old_root_vpid);
    // 插入 (sep_key, right_child_vpid)
    internal_insert(&mut new_root_bytes, &sep_key, right_child_vpid)?;
    // 分配新 vpid 并持久化
    let new_root_vpid = pager
        .create(crate::page_pool::PageBuf::from_vec(new_root_bytes))
        .await?;
    Ok(new_root_vpid)
}
