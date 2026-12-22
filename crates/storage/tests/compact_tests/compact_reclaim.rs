use super::helpers::{fill_and_sparsify, make_page, read_and_analyze, setup_pager};
use super::*;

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
