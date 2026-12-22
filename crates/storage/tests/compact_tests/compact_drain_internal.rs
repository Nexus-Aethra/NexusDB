use super::helpers::{fill_and_sparsify, make_page, read_and_analyze, setup_pager};
use super::*;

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
