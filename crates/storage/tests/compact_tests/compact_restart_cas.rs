use super::helpers::{
    fill_and_sparsify, make_page, make_page_sized, read_and_analyze, setup_pager, setup_pager_sized,
};
use super::*;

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
