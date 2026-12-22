use super::*;

/// 构造带合法 page header 的测试页 (magic "LCBP" + page_type=3;
/// vpid 字段由 submit 自动覆盖). compact 判活依赖 header 自描述,
/// 与生产 B+ 树页 (page crate 构造) 同约定.
pub(super) fn make_page(fill: u8) -> storage::page_pool::PageBuf {
    make_page_sized(fill, PAGE_SIZE)
}

pub(super) fn make_page_sized(fill: u8, page_size: usize) -> storage::page_pool::PageBuf {
    let mut p = storage::page_pool::PageBuf::alloc_sized(page_size);
    page::page_init_header(&mut p, page::PageType::Leaf);
    p[page::PAGE_HEADER_SIZE..].fill(fill);
    page::page_set_checksum(&mut p);
    p
}

pub(super) fn setup_pager(tmp: &tempfile::TempDir) -> Pager {
    setup_pager_sized(tmp, PAGE_SIZE)
}

pub(super) fn setup_pager_sized(tmp: &tempfile::TempDir, page_size: usize) -> Pager {
    let mate = tmp.path().join("page.mate");
    std::fs::File::create(&mate)
        .unwrap()
        .write_all(&vec![0u8; 1024 * 1024])
        .unwrap();
    let meta = MetaCache::open(&mate).unwrap();
    let block_path = tmp.path().join("000001.block");
    let f = std::fs::File::create(&block_path).unwrap();
    f.set_len(16 * 1024 * 1024).unwrap();
    let mut pid_alloc = PidAllocator::new(0, 0, 1);
    if page_size != PAGE_SIZE {
        pid_alloc = PidAllocator::empty();
        pid_alloc.set_initial_for_page_size(page_size, 0, 0, 1);
    }
    let vpid_alloc = if page_size == PAGE_SIZE {
        VpidAllocator::new(0)
    } else {
        VpidAllocator::new(1)
    };
    Pager::new(
        tmp.path().to_path_buf(),
        meta,
        vpid_alloc,
        pid_alloc,
        ChunkList::new(32),
        NowChunks::new(),
        ChunkWriter::new(&block_path).unwrap(),
    )
}

/// 按 start_compact 布局读 live 页 → analyze (与生产协程同路径).
pub(super) async fn read_and_analyze(
    pager: &mut Pager,
    rj: CompactReadJob,
) -> Option<CompactWriteJob> {
    let mut items = Vec::with_capacity(rj.layout.src_live.len());
    for (_, pid, slot) in &rj.layout.src_live {
        let key = storage::PageKey {
            file_id: pid.file_id(),
            chunk_idx: pid.chunk_idx(),
        };
        items.push((
            *slot,
            rj.io
                .read_page(&rj.dir, key, *slot, rj.page_size)
                .await
                .unwrap(),
        ));
    }
    pager.analyze_compact_read(CompactReadDone {
        dst: rj.dst,
        src: rj.src,
        dst_fresh: rj.dst_fresh,
        layout: rj.layout,
        items: Ok(items),
    })
}

/// 造场景: 创建 n 页 → flush 落盘 → COW 更新 stale 集合让旧 chunk 稀疏.
/// 返回创建的 vpid 列表.
pub(super) async fn fill_and_sparsify(
    pager: &mut Pager,
    total: usize,
    keep_alive: &[u64],
) -> Vec<u64> {
    fill_and_sparsify_sized(pager, total, keep_alive, PAGE_SIZE).await
}

pub(super) async fn fill_and_sparsify_sized(
    pager: &mut Pager,
    total: usize,
    keep_alive: &[u64],
    page_size: usize,
) -> Vec<u64> {
    let mut vpids = Vec::with_capacity(total);
    for i in 0..total {
        let page = make_page_sized((i % 251) as u8 + 1, page_size);
        vpids.push(pager.create(page).await.unwrap());
    }
    pager.flush().await.unwrap(); // 全部落盘, nowchunks 清空 → 后续更新走 COW

    // COW 更新除 keep_alive 外的全部 vpid → 旧 chunk 只剩 keep_alive 活页
    for &vpid in &vpids {
        if keep_alive.contains(&vpid) {
            continue;
        }
        let mut b = PageWriteBatch::new();
        b.add(vpid, make_page_sized(0xEE, page_size));
        b.submit(pager).await.unwrap();
    }
    pager.flush().await.unwrap(); // 新写落盘
    vpids
}
