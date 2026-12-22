use super::helpers::{
    fill_and_sparsify, fill_and_sparsify_sized, read_and_analyze, setup_pager, setup_pager_sized,
};
use super::*;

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
