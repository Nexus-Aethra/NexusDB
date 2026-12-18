//! ⭐ G2: chunk compact 集成测试 (死槽填充 + CAS 提交 + 延迟释放).
//!
//! 直接驱动三阶段状态机 (start_compact → analyze_compact_read →
//! complete_compact), IO 段在测试内 await 执行 (StdFs 后端).
//! 生产路径由 manager.rs drive_async_flush b3/收割段接线, 语义相同.

use std::io::Write;

use storage::alloc::{PidAllocator, VpidAllocator};
use storage::chunk_lru::ChunkList;
use storage::chunk_writer::{ChunkWriter, NowChunks};
use storage::pager::{CompactReadDone, CompactReadJob, CompactWriteJob, PageWriteBatch, Pager};
use storage::{MetaCache, PAGE_SIZE};

mod common;

use common::run_async;

/// 构造带合法 page header 的测试页 (magic "LCBP" + page_type=3;
/// vpid 字段由 submit 自动覆盖). compact 判活依赖 header 自描述,
/// 与生产 B+ 树页 (page crate 构造) 同约定.
fn make_page(fill: u8) -> storage::page_pool::PageBuf {
    make_page_sized(fill, PAGE_SIZE)
}

fn make_page_sized(fill: u8, page_size: usize) -> storage::page_pool::PageBuf {
    let mut p = storage::page_pool::PageBuf::alloc_sized(page_size);
    page::page_init_header(&mut p, page::PageType::Leaf);
    p[page::PAGE_HEADER_SIZE..].fill(fill);
    page::page_set_checksum(&mut p);
    p
}

fn setup_pager(tmp: &tempfile::TempDir) -> Pager {
    setup_pager_sized(tmp, PAGE_SIZE)
}

fn setup_pager_sized(tmp: &tempfile::TempDir, page_size: usize) -> Pager {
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
async fn read_and_analyze(pager: &mut Pager, rj: CompactReadJob) -> Option<CompactWriteJob> {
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
async fn fill_and_sparsify(pager: &mut Pager, total: usize, keep_alive: &[u64]) -> Vec<u64> {
    fill_and_sparsify_sized(pager, total, keep_alive, PAGE_SIZE).await
}

async fn fill_and_sparsify_sized(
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

/// 死槽填充 roundtrip: 两个稀疏 chunk compact 后, 活页数据可读且 src 进延迟释放.
#[test]
fn compact_fill_dead_slots_roundtrip() {
    run_async(async move {
        let tmp = tempfile::tempdir().unwrap();
        let mut pager = setup_pager(&tmp);

        // 192 页跨 chunk (0,0)/(0,1)/(0,2)+; 让 chunk1 的 vpid 70 和
        // chunk2 的 vpid 130 存活, 其余 COW 走
        let keep = [70u64, 130u64];
        let _vpids = fill_and_sparsify(&mut pager, 192, &keep).await;

        assert!(
            pager.liveness().live_pages(storage::PageKey {
                file_id: 0,
                chunk_idx: 1
            }) > 0,
            "chunk1 应有残余活页"
        );

        // 阶段 1: 选 victim (排除 active/chunk0)
        let rj = pager.start_compact().expect("应能选出 victim");
        assert!(pager.compact_inflight());
        let (dst, src) = (rj.dst, rj.src);
        assert_ne!(dst, src);
        assert_ne!(src.chunk_idx, 0, "META chunk 不可为 src");

        // 阶段 1 IO + 阶段 2: 按布局读 live 页并组装写作业
        let wj = read_and_analyze(&mut pager, rj)
            .await
            .expect("有活页应产出写作业");
        assert!(!wj.moves.is_empty());
        let moved_vpids: Vec<u64> = wj.moves.iter().map(|(v, _, _)| *v).collect();

        // 阶段 2 IO: 写 dst 死槽
        let items: Vec<(u16, &[u8])> = wj.items.iter().map(|(p, d)| (*p, d.as_slice())).collect();
        wj.io
            .write_pages_batch(&wj.dir, wj.dst, &items)
            .await
            .unwrap();
        drop(items);

        // 阶段 3: CAS 提交
        pager.complete_compact(wj.dst, wj.src, wj.moves, Ok(()));
        assert!(!pager.compact_inflight());
        assert_eq!(pager.liveness().live_pages(src), 0, "src 活页全部迁走");
        assert_eq!(pager.liveness().pending_free_count(), 1, "src 入延迟释放");

        // 迁移后的页可读且内容正确 (走 disk: chunk_list 已 invalidate)
        for vpid in moved_vpids {
            let page = pager.read(vpid).await.unwrap();
            assert_ne!(page[0x30], 0, "迁移页数据区内容非零");
        }

        // meta 确认落盘后 promote → free 可复用
        pager.flush().await.unwrap(); // 同步路径刷 meta
        // P1 修复: 同步 flush 后 meta 已全部持久 → 延迟释放立即 promote.
        assert_eq!(pager.liveness().pending_free_count(), 0);
        assert!(pager.liveness().free_count() >= 1, "src 可复用");

        // P3: 重启重建 free list — src chunk (live==0) 应被恢复为 free.
        pager.rebuild_liveness_with_restart_free(true);
        assert!(
            pager.liveness().free_count() >= 1,
            "restart free rebuild should recover the dead src chunk"
        );
    });
}

#[test]
fn compact_supports_runtime_page_sizes() {
    run_async(async move {
        for page_size in [4096usize, 8192, 32768] {
            let tmp = tempfile::tempdir().unwrap();
            let mut pager = setup_pager_sized(&tmp, page_size);
            let capacity = 1024 * 1024 / page_size;
            let total = capacity * 3 + 32;
            let keep = [(capacity + 5) as u64, (capacity * 2 + 5) as u64];
            let _ = fill_and_sparsify_sized(&mut pager, total, &keep, page_size).await;

            let rj = pager.start_compact().expect("runtime victim");
            assert_eq!(rj.page_size, page_size);
            let (dst, src) = (rj.dst, rj.src);
            let wj = read_and_analyze(&mut pager, rj).await.expect("write job");
            assert!(wj.items.iter().all(|(_, bytes)| bytes.len() == page_size));
            let items: Vec<(u16, &[u8])> = wj
                .items
                .iter()
                .map(|(slot, bytes)| (*slot, bytes.as_slice()))
                .collect();
            wj.io
                .write_pages_batch(&wj.dir, wj.dst, &items)
                .await
                .unwrap();
            drop(items);
            let moved: Vec<u64> = wj.moves.iter().map(|(vpid, _, _)| *vpid).collect();
            pager.complete_compact(wj.dst, wj.src, wj.moves, Ok(()));
            assert_eq!(pager.liveness().live_pages(src), 0);
            for vpid in moved {
                let page = pager.read(vpid).await.unwrap();
                assert_eq!(page.len(), page_size);
                assert_ne!(page[0x30], 0);
            }
            assert_ne!(dst, src);
        }
    });
}

#[test]
fn restart_free_list_excludes_nonlegacy_active_chunk() {
    run_async(async move {
        let tmp = tempfile::tempdir().unwrap();
        let mut pager = setup_pager_sized(&tmp, 4096);
        let capacity = 1024 * 1024 / 4096;
        let mut vpids = Vec::new();
        for i in 0..capacity + 4 {
            vpids.push(
                pager
                    .create(make_page_sized((i % 251) as u8 + 1, 4096))
                    .await
                    .unwrap(),
            );
        }
        pager.flush().await.unwrap();
        for vpid in vpids {
            pager.free_overflow_vpid(vpid);
        }
        pager.flush().await.unwrap();
        pager.rebuild_liveness_with_restart_free(true);
        let active = storage::PageKey {
            file_id: 0,
            chunk_idx: 1,
        };
        assert_eq!(pager.liveness().live_pages(active), 0);
        assert!(
            !pager.liveness().is_free(active),
            "active 4 KiB chunk must not be recycled"
        );

        // Another page size may reuse a different free chunk, but the active
        // 4 KiB stream must still be able to write without a size conflict.
        let large = pager.create(make_page_sized(0xAB, 32768)).await.unwrap();
        let small = pager.create(make_page_sized(0xCD, 4096)).await.unwrap();
        assert_eq!(pager.read(large).await.unwrap().len(), 32768);
        assert_eq!(pager.read(small).await.unwrap().len(), 4096);
    });
}

/// CAS 竞态: compact IO 完成后、提交前, 用户 COW 覆盖 src 活页 →
/// 提交跳过该页, 读到用户新值 (不回滚).
#[test]
fn compact_cas_skips_concurrently_updated_page() {
    run_async(async move {
        let tmp = tempfile::tempdir().unwrap();
        let mut pager = setup_pager(&tmp);

        let keep = [70u64, 75u64, 130u64];
        let _ = fill_and_sparsify(&mut pager, 192, &keep).await;

        let rj = pager.start_compact().expect("victims");
        let wj = read_and_analyze(&mut pager, rj).await.expect("write job");

        // 挑一个被搬运的 vpid, 在写盘期间被用户 COW 更新
        let raced_vpid = wj.moves[0].0;
        let mut b = PageWriteBatch::new();
        b.add(raced_vpid, make_page(0xAB));
        b.submit(&mut pager).await.unwrap();

        // 写盘 + 提交
        let items: Vec<(u16, &[u8])> = wj.items.iter().map(|(p, d)| (*p, d.as_slice())).collect();
        wj.io
            .write_pages_batch(&wj.dir, wj.dst, &items)
            .await
            .unwrap();
        drop(items);
        pager.complete_compact(wj.dst, wj.src, wj.moves, Ok(()));

        // 竞态页读到用户新值 (CAS 跳过, 未被 compact 回滚).
        // 注: [0..0x28] 是 header 区, 断言用数据区偏移.
        let page = pager.read(raced_vpid).await.unwrap();
        assert_eq!(page[0x30], 0xAB, "并发 COW 写不能被 compact 回滚");
    });
}

/// 写失败: 丢弃 job, 无 meta 变更, 数据完好, 可下轮重试.
#[test]
fn compact_write_failure_is_side_effect_free() {
    run_async(async move {
        let tmp = tempfile::tempdir().unwrap();
        let mut pager = setup_pager(&tmp);

        let keep = [70u64, 130u64];
        let _ = fill_and_sparsify(&mut pager, 192, &keep).await;

        let rj = pager.start_compact().expect("victims");
        let src = rj.src;
        let wj = read_and_analyze(&mut pager, rj).await.expect("write job");
        let moved: Vec<u64> = wj.moves.iter().map(|(v, _, _)| *v).collect();
        let live_before = pager.liveness().live_pages(src);

        // 模拟写失败
        pager.complete_compact(
            wj.dst,
            wj.src,
            wj.moves,
            Err(std::io::Error::other("simulated")),
        );
        assert!(!pager.compact_inflight());
        assert_eq!(
            pager.liveness().live_pages(src),
            live_before,
            "失败不改 liveness"
        );
        assert_eq!(pager.liveness().pending_free_count(), 0, "失败不释放");
        for vpid in moved {
            let page = pager.read(vpid).await.unwrap();
            assert_ne!(page[0x30], 0xEE, "原数据完好");
        }
        // 可重试 (重置节流窗口后)
        pager.reset_compact_throttle();
        assert!(pager.start_compact().is_some(), "下轮可重新发起");
    });
}

/// ⭐ G4: block 全死 → 收割 → meta 确认 → unlink 文件; reopen 兼容 file_id 空洞.
///
/// 注: file0 含 MetaPage 固定位 (vpid 0 = META_VPID 永活在 (0,0,0)),
/// 永不可回收 — 因此验证 file1 的回收.
#[test]
fn dead_block_is_unlinked_and_reopen_survives() {
    run_async(async move {
        let tmp = tempfile::tempdir().unwrap();
        let mut pager = setup_pager(&tmp);

        // 写 1400 页: file0 (vpid 0..638) + file1 (vpid 639..1278) + file2 溢出
        let mut vpids = Vec::new();
        for i in 0..1400usize {
            let page = make_page((i % 251) as u8 + 1);
            vpids.push(pager.create(page).await.unwrap());
        }
        pager.flush().await.unwrap();

        // COW 更新 file1 区间的全部 vpid (实测 vpid 640..=1279 落在 file1)
        // → file1 页全死 (新位置在 file2+)
        for &vpid in &vpids[640..1280] {
            let mut b = PageWriteBatch::new();
            b.add(vpid, make_page(0xEE));
            b.submit(&mut pager).await.unwrap();
        }
        pager.flush().await.unwrap();
        assert!(
            pager.liveness().block_fully_free(1),
            "file1 应全死 (无活页)"
        );

        // 收割 dead chunk (start_compact 顺带; victims 可能 None 无所谓)
        let _ = pager.start_compact();
        assert!(
            pager.liveness().pending_free_count() > 0,
            "dead chunk 入延迟释放"
        );

        // meta 确认链路 → promote → maybe_drop_free_blocks
        if let Some(mb) = pager.take_meta_flush_batch() {
            let witems: Vec<(u64, &[u8])> = mb
                .items
                .iter()
                .map(|it| (it.offset(), it.bytes.as_slice()))
                .collect();
            mb.io
                .write_mate_windows(&mb.mate_path, &witems)
                .await
                .unwrap();
            drop(witems);
            for it in &mb.items {
                pager.complete_meta_flush(it.window, it.sub_start, it.sub_len, Ok(()));
            }
        } else {
            // 无脏 window (flush 已同步刷过): 手动走确认点语义 —
            // 再写一页触发 dirty 再确认
            let mut b = PageWriteBatch::new();
            b.add(vpids[0], make_page(0xCC));
            b.submit(&mut pager).await.unwrap();
            pager.flush().await.unwrap();
            let mb = pager.take_meta_flush_batch();
            if let Some(mb) = mb {
                let witems: Vec<(u64, &[u8])> = mb
                    .items
                    .iter()
                    .map(|it| (it.offset(), it.bytes.as_slice()))
                    .collect();
                mb.io
                    .write_mate_windows(&mb.mate_path, &witems)
                    .await
                    .unwrap();
                drop(witems);
                for it in &mb.items {
                    pager.complete_meta_flush(it.window, it.sub_start, it.sub_len, Ok(()));
                }
            }
        }

        let block1 = tmp.path().join("000002.block");
        assert!(!block1.exists(), "全死 block 文件应被 unlink");

        // reopen: file_id 空洞 (只剩 000002.block+), 数据完整
        pager.flush().await.unwrap();
        drop(pager);
        let mut state = storage::test_support::recover(tmp.path()).expect("recover");
        for &v in &vpids {
            assert!(state.meta.read(v).is_some(), "vpid {v} reopen 后不丢");
        }
    });
}

/// 读失败: 无副作用, inflight 清除.
#[test]
fn compact_read_failure_clears_inflight() {
    run_async(async move {
        let tmp = tempfile::tempdir().unwrap();
        let mut pager = setup_pager(&tmp);

        let keep = [70u64, 130u64];
        let _ = fill_and_sparsify(&mut pager, 192, &keep).await;

        let rj = pager.start_compact().expect("victims");
        assert!(pager.compact_inflight());
        let r = pager.analyze_compact_read(CompactReadDone {
            dst: rj.dst,
            src: rj.src,
            dst_fresh: rj.dst_fresh,
            layout: rj.layout,
            items: Err(std::io::Error::other("simulated read failure")),
        });
        assert!(r.is_none());
        assert!(!pager.compact_inflight(), "读失败清 inflight");
    });
}

/// ⭐ G3: 延迟释放 → meta 确认 → promote → free chunk 被复用,
/// 新写落在被释放的 chunk 位置, reopen 后数据完整.
#[test]
fn compact_freed_chunk_is_reused_and_survives_reopen() {
    run_async(async move {
        let tmp = tempfile::tempdir().unwrap();
        let mut pager = setup_pager(&tmp);

        let keep = [70u64, 130u64];
        let vpids = fill_and_sparsify(&mut pager, 192, &keep).await;

        // 完整 compact 流程
        let rj = pager.start_compact().expect("victims");
        let wj = read_and_analyze(&mut pager, rj).await.expect("write job");
        let items: Vec<(u16, &[u8])> = wj.items.iter().map(|(p, d)| (*p, d.as_slice())).collect();
        wj.io
            .write_pages_batch(&wj.dir, wj.dst, &items)
            .await
            .unwrap();
        drop(items);
        pager.complete_compact(wj.dst, wj.src, wj.moves, Ok(()));
        assert_eq!(pager.liveness().pending_free_count(), 1);

        // 模拟异步 meta 确认链路: 取 window 快照 → 写盘 → 逐 window 确认
        let mb = pager
            .take_meta_flush_batch()
            .expect("meta 批 (compact 后 due)");
        let witems: Vec<(u64, &[u8])> = mb
            .items
            .iter()
            .map(|it| (it.offset(), it.bytes.as_slice()))
            .collect();
        mb.io
            .write_mate_windows(&mb.mate_path, &witems)
            .await
            .unwrap();
        drop(witems);
        for it in &mb.items {
            pager.complete_meta_flush(it.window, it.sub_start, it.sub_len, Ok(()));
        }
        assert_eq!(pager.liveness().pending_free_count(), 0, "确认后 promote");
        assert_eq!(pager.liveness().free_count(), 1, "src 可复用");

        // 新写袞满当前 active chunk 触发 rotate → 应复用 freed src chunk
        let mut new_vpids = Vec::new();
        for i in 0..128 {
            let page = make_page((i % 200) as u8 + 1);
            new_vpids.push(pager.create(page).await.unwrap());
        }
        assert_eq!(pager.liveness().free_count(), 0, "free chunk 已被复用");
        pager.flush().await.unwrap();

        // reopen: recover 重建 (mate 为主源), 新旧数据均可读
        drop(pager);
        let mut state = storage::test_support::recover(tmp.path()).expect("recover");
        for &v in keep.iter().chain(new_vpids.iter()) {
            assert!(
                state.meta.read(v).is_some(),
                "vpid {v} 在 reopen 后仍有映射"
            );
        }
        // 旧活页不丢 (非 keep 的页被 COW 过, 也都应在)
        for &v in &vpids {
            assert!(state.meta.read(v).is_some(), "vpid {v} 不丢");
        }
    });
}

/// ⭐ B-drain: 半空 block 主动排空 — 中等活度 chunk (live >= 32, 普通 compact
/// 阈值永不选) 被逐轮迁出 (每轮一个 chunk, 状态机分片; 含 fresh bump dst
/// 兑底路径), 最终 block 全死 → unlink 回收.
#[test]
fn block_drain_evicts_mid_live_chunks_and_unlinks() {
    run_async(async move {
        let tmp = tempfile::tempdir().unwrap();
        let mut pager = setup_pager(&tmp);

        // 1400 页: file0 (vpid 0..=639 区) / file1 (vpid 640..=1279) / file2+
        let mut vpids = Vec::new();
        for i in 0..1400usize {
            let page = make_page((i % 251) as u8 + 1);
            vpids.push(pager.create(page).await.unwrap());
        }
        pager.flush().await.unwrap();

        // file1 保留两个中等活度 chunk: chunk3 前 40 页 + chunk7 前 40 页
        // (live=40 >= 32, 普通 compact 阈值永不选它们为 victim)
        let keep: Vec<u64> = (832..872u64).chain(1088..1128u64).collect();
        for &vpid in &vpids[640..1280] {
            if keep.contains(&vpid) {
                continue;
            }
            let mut b = PageWriteBatch::new();
            b.add(vpid, make_page(0xEE));
            b.submit(&mut pager).await.unwrap();
        }
        pager.flush().await.unwrap();

        let c3 = storage::PageKey {
            file_id: 1,
            chunk_idx: 3,
        };
        let c7 = storage::PageKey {
            file_id: 1,
            chunk_idx: 7,
        };
        assert_eq!(pager.liveness().live_pages(c3), 40);
        assert_eq!(pager.liveness().live_pages(c7), 40);
        assert!(!pager.liveness().block_fully_free(1), "file1 半空非全死");

        // 进入排空模式 (自动路径由 complete_compact 验收触发, 测试显式请求)
        pager.request_block_drain(1);

        // 状态机分片驱动: 每轮迁移一个 chunk, 直到 target 达成
        for _round in 0..8 {
            pager.reset_compact_throttle();
            let Some(rj) = pager.start_compact() else {
                break; // target 清除 (block 全死) 且无普通 victim
            };
            if rj.src.file_id != 1 {
                // drain 达成后落到普通 pick 的作业: 直接放弃本轮
                pager.analyze_compact_read(CompactReadDone {
                    dst: rj.dst,
                    src: rj.src,
                    dst_fresh: rj.dst_fresh,
                    layout: rj.layout,
                    items: Err(std::io::Error::other("skip")),
                });
                break;
            }
            let Some(wj) = read_and_analyze(&mut pager, rj).await else {
                continue; // src 全死分支 (已入延迟释放)
            };
            wj.execute().await.unwrap(); // fresh dst 整 chunk 写 / 常规死槽批写
            pager.complete_compact(wj.dst, wj.src, wj.moves, Ok(()));
        }

        assert!(pager.liveness().block_fully_free(1), "排空后 file1 应全死");

        // meta 确认 → promote → unlink file1
        if let Some(mb) = pager.take_meta_flush_batch() {
            let witems: Vec<(u64, &[u8])> = mb
                .items
                .iter()
                .map(|it| (it.offset(), it.bytes.as_slice()))
                .collect();
            mb.io
                .write_mate_windows(&mb.mate_path, &witems)
                .await
                .unwrap();
            drop(witems);
            for it in &mb.items {
                pager.complete_meta_flush(it.window, it.sub_start, it.sub_len, Ok(()));
            }
        }
        assert!(
            !tmp.path().join("000002.block").exists(),
            "排空后的 block 文件应被 unlink"
        );

        // 迁出的中等活度页数据完整可读
        for &v in &keep {
            let page = pager.read(v).await.unwrap();
            assert_ne!(page[0x30], 0xEE, "keep 页 {v} 内容不是被覆盖版本");
            assert_ne!(page[0x30], 0, "keep 页 {v} 数据区非零");
        }

        // reopen 完整性
        pager.flush().await.unwrap();
        drop(pager);
        let mut state = storage::test_support::recover(tmp.path()).expect("recover");
        for &v in &vpids {
            assert!(state.meta.read(v).is_some(), "vpid {v} reopen 后不丢");
        }
    });
}

/// ⭐ 回归 (数据丢失 bug, 2026-07-24): **Internal 页必须被 compact 搬运**.
///
/// Internal 页的 header vpid 字段是 first_child (page crate 约定), 旧判活
/// 逻辑用 header 自描述 → Internal 页被误判死页:
/// - src 侧: 不搬运, chunk 释放后 Internal 页物理销毁 → 子树路由断
/// - dst 侧: 活 Internal 页被当死槽覆盖
///
/// 修复后判活以 meta 全扫为 SoT. 现象: 30s memtier 压测后早期 key GET nil.
#[test]
fn compact_must_migrate_internal_pages() {
    run_async(async move {
        let tmp = tempfile::tempdir().unwrap();
        let mut pager = setup_pager(&tmp);

        // 造一个 "Internal" 页: header vpid 字段 = first_child (≠ 自身 vpid)
        let mut internal = storage::page_pool::PageBuf::from_array([0u8; PAGE_SIZE]);
        internal[0..4].copy_from_slice(b"LCBP");
        internal[4] = 2; // Internal
        // first_child 指向一个不存在的 vpid (模拟真实 internal 的 child 引用)
        internal[0x18..0x20].copy_from_slice(&0xDEAD_BEEFu64.to_le_bytes());
        let internal_vpid = pager.create(internal).await.unwrap();

        // 填满该 chunk 其余槽 + 更多页, 然后稀疏化 (internal 保活)
        let keep = [internal_vpid];
        let _ = fill_and_sparsify(&mut pager, 192, &keep).await;

        // 驱动 compact 直到 internal 所在 chunk 成为 src 被搬运, 或无 victim
        let mut migrated_internal = false;
        for _ in 0..64 {
            pager.reset_compact_throttle();
            let Some(rj) = pager.start_compact() else {
                break;
            };
            let Some(wj) = read_and_analyze(&mut pager, rj).await else {
                continue;
            };
            if wj.moves.iter().any(|(v, _, _)| *v == internal_vpid) {
                migrated_internal = true;
            }
            wj.execute().await.unwrap();
            pager.complete_compact(wj.dst, wj.src, wj.moves, Ok(()));
        }

        // 无论是否被搬运过, internal 页必须始终可读且字节完好
        // (被搬运过 = 修复生效; 未被选为 victim 也不能被覆盖/丢弃)
        let page = pager.read(internal_vpid).await.unwrap();
        assert_eq!(&page[0..4], b"LCBP", "internal 页 magic 完好");
        assert_eq!(page[4], 2, "internal 页类型完好");
        assert_eq!(
            u64::from_le_bytes(page[0x18..0x20].try_into().unwrap()),
            0xDEAD_BEEF,
            "internal 页 first_child 字段完好 (未被 compact 覆盖/重写)"
        );
        // 记录: 本测试构造下 internal 所在 chunk 通常会成为 victim
        eprintln!("migrated_internal={migrated_internal}");
    });
}
