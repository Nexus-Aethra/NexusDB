use std::io;

use crate::file_at::FileAt;
use crate::meta_cache::MetaCache;
use crate::meta_page::{META_PID, META_VPID, MetaPage};

/// 写一个空的 MetaPage 到 block_dir/000001.block 的 chunk 0 page 0 (offset 0),
/// 并在 MetaCache 中登记 vpid 0 → META_PID.
///
/// **调用场景**: `StorageEngine::open` 时, 如果 recover 发现 vpid 0 未映射 (全新库),
/// 则认为 MetaPage 还没初始化, 主动写一个空 MetaPage 落盘 + 注册映射.
///
/// **不更新 vpid_alloc**: 调用方负责设置 `vpid_alloc` 起点 (本函数不感知 alloc).
pub(crate) fn init_meta_page(block_dir: &std::path::Path, meta: &mut MetaCache) -> io::Result<()> {
    // 1. 构造空 MetaPage 字节
    let meta_page = MetaPage::new_empty();
    let bytes = meta_page.flush();

    // 2. 写盘: block_dir/000001.block, offset 0 (chunk 0 page 0)
    // ⭐ 2026-10-17 (审计新 P1-3): 必须 truncate(false) — 旧实现
    // truncate(true): 当 recover 因故未识别 MetaPage 映射 (meta 判定失误)
    // 而走到"全新库"分支时, 打开动作会把**含真实数据的整个文件清空** —
    // 一次误判即全量数据毁灭. 只写 page 0, 文件其余字节原样保留
    // (chunk_writer.rs:598 早有同样的教训与注释).
    let block_path = block_dir.join("000001.block");
    let f = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(&block_path)?;
    // use FileExt for write_all_at
    f.write_all_at(&bytes, 0)?;
    f.sync_all()?;
    drop(f);

    // 3. 在 MetaCache 中登记 vpid 0 → META_PID
    meta.write(META_VPID, META_PID);

    Ok(())
}
