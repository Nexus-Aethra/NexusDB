use super::*;
use crate::types::{PAGE_SIZE, PID_ALIVE, PageKey, PidLocation};

fn pid(file_id: u32, chunk_idx: u8, page_idx: u16) -> PidLocation {
    PidLocation {
        file_id,
        chunk_idx,
        page_idx,
        flags: PID_ALIVE,
    }
}

#[test]
fn alloc_dead_roundtrip() {
    let mut lv = ChunkLiveness::new();
    lv.on_page_alloc(pid(0, 0, 0), 1);
    lv.on_page_alloc(pid(0, 0, 1), 1);
    lv.on_page_alloc(pid(0, 1, 0), 1);
    assert_eq!(
        lv.live_pages(PageKey {
            file_id: 0,
            chunk_idx: 0
        }),
        2
    );
    assert_eq!(
        lv.live_pages(PageKey {
            file_id: 0,
            chunk_idx: 1
        }),
        1
    );
    assert!(!lv.block_fully_free(0));
    assert_eq!(lv.live_chunks(), 2, "chunk (0,0)/(0,1) 活跃");
    assert_eq!(lv.allocated_chunks(), 2);

    lv.on_page_dead(pid(0, 0, 0));
    lv.on_page_dead(pid(0, 0, 1));
    lv.on_page_dead(pid(0, 1, 0));
    assert_eq!(
        lv.live_pages(PageKey {
            file_id: 0,
            chunk_idx: 0
        }),
        0
    );
    assert!(lv.block_fully_free(0), "全部死光后 block 无活跃 chunk");
    assert_eq!(lv.live_chunks(), 0);
}

/// P3: 重启水位内 dead chunk 恢复为 free; META/当前 chunk 排除.
#[test]
fn restart_rebuild_recovers_dead_chunks_below_high_water() {
    let mut lv = ChunkLiveness::new();
    lv.on_page_alloc(pid(0, 0, 0), 1); // chunk 0 (META) live
    lv.on_page_alloc(pid(0, 1, 0), 2); // chunk 1 live then dead
    lv.on_page_alloc(pid(0, 1, 1), 3);
    lv.on_page_dead(pid(0, 1, 0));
    lv.on_page_dead(pid(0, 1, 1));
    lv.on_page_alloc(pid(0, 2, 0), 4); // chunk 2 current
    lv.recover_free_chunks_below(3, |idx| idx == 0 || idx == 2);
    assert_eq!(lv.free_count(), 1);
    assert!(
        lv.is_free(PageKey {
            file_id: 0,
            chunk_idx: 1
        }),
        "dead chunk recovered"
    );
    assert!(
        !lv.is_free(PageKey {
            file_id: 0,
            chunk_idx: 0
        }),
        "META excluded"
    );
    assert!(
        !lv.is_free(PageKey {
            file_id: 0,
            chunk_idx: 2
        }),
        "current excluded"
    );
}

/// per-chunk vpid 槽索引: alloc 写入、dead 清空、forget_block 全清.
#[test]
fn vpid_slots_track_alloc_and_dead() {
    let mut lv = ChunkLiveness::new();
    let key = PageKey {
        file_id: 0,
        chunk_idx: 1,
    };
    lv.on_page_alloc(pid(0, 1, 3), 42);
    assert_eq!(lv.vpid_slots(key).expect("chunk indexed")[3], 42);
    assert_eq!(lv.vpid_slots(key).unwrap()[0], ChunkLiveness::EMPTY_VPID);
    lv.on_page_dead(pid(0, 1, 3));
    assert!(lv.vpid_slots(key).is_none(), "活页归零移除索引");
    lv.on_page_alloc(pid(0, 1, 0), 7);
    assert_eq!(lv.vpid_slots(key).unwrap()[0], 7);
    lv.forget_block(0);
    assert!(lv.vpid_slots(key).is_none(), "forget_block 移除索引");
}

#[test]
fn pick_victims_smallest_two_with_cap() {
    let mut lv = ChunkLiveness::new();
    // chunk (0,0): 2 活页; (0,1): 5 活页; (0,2): 40 活页 (超阈值)
    for i in 0..2 {
        lv.on_page_alloc(pid(0, 0, i), 1);
    }
    for i in 0..5 {
        lv.on_page_alloc(pid(0, 1, i), 1);
    }
    for i in 0..40 {
        lv.on_page_alloc(pid(0, 2, i), 1);
    }
    let (dst, src) = lv.pick_compact_victims(32, &|_| false).expect("victims");
    // src = live 最小 (0,0), dst = 次小 (0,1)
    assert_eq!(
        src,
        PageKey {
            file_id: 0,
            chunk_idx: 0
        }
    );
    assert_eq!(
        dst,
        PageKey {
            file_id: 0,
            chunk_idx: 1
        }
    );
}

#[test]
fn pick_victims_respects_exclude_and_sum_cap() {
    let mut lv = ChunkLiveness::new();
    for i in 0..30 {
        lv.on_page_alloc(pid(0, 0, i), 1);
    }
    for i in 0..31 {
        lv.on_page_alloc(pid(0, 1, i), 1);
    }
    // 30 + 31 <= 64: 可 compact
    assert!(lv.pick_compact_victims(32, &|_| false).is_some());
    // 排除其一 → 只剩一个候选 → None
    assert!(
        lv.pick_compact_victims(32, &|k| k.chunk_idx == 0).is_none(),
        "单候选不触发"
    );

    // 再加活页让 sum 超 64 → None
    let mut lv2 = ChunkLiveness::new();
    for i in 0..33 {
        lv2.on_page_alloc(pid(0, 0, i), 1);
    }
    for i in 0..33 {
        lv2.on_page_alloc(pid(0, 1, i), 1);
    }
    assert!(
        lv2.pick_compact_victims(64, &|_| false).is_none(),
        "33+33 > 64 不可合并"
    );
}

#[test]
fn block_drain_pickers() {
    let mut lv = ChunkLiveness::new();
    // file0: 2 个活 chunk; file1: 1 个活 chunk (更少 → 候选)
    for i in 0..10 {
        lv.on_page_alloc(pid(0, 0, i), 1);
    }
    for i in 0..5 {
        lv.on_page_alloc(pid(0, 3, i), 1);
    }
    for i in 0..40 {
        lv.on_page_alloc(pid(1, 2, i), 1);
    }

    // 候选 = file1 (active=1 < file0 的 2)
    assert_eq!(lv.pick_block_drain_candidate(3, &|_| false), Some(1));
    // 排除 file1 → file0
    assert_eq!(lv.pick_block_drain_candidate(3, &|f| f == 1), Some(0));
    // 阈值 1 时 file0 (active=2) 不入选
    assert_eq!(lv.pick_block_drain_candidate(1, &|f| f == 1), None);

    // block 内 src: file0 选 live 最小的 chunk3 (5 < 10)
    assert_eq!(
        lv.pick_src_in_block(0, &|_| false),
        Some(PageKey {
            file_id: 0,
            chunk_idx: 3
        })
    );
    // dst 容量: need=40 → 需 live <= 24 的宿主 → chunk(0,3) live=5 最小
    assert_eq!(
        lv.pick_dst_for_page_size(PAGE_SIZE, 40, &|_| false),
        Some(PageKey {
            file_id: 0,
            chunk_idx: 3
        })
    );
    // need=60 → 无宿主 (5+60 / 10+60 / 40+60 均 > 64)
    assert_eq!(lv.pick_dst_for_page_size(PAGE_SIZE, 60, &|_| false), None);
}

#[test]
fn pending_free_promote_flow() {
    let mut lv = ChunkLiveness::new();
    let key = PageKey {
        file_id: 0,
        chunk_idx: 3,
    };
    lv.stage_pending_free(key);
    lv.stage_pending_free(key); // 幂等
    assert_eq!(lv.pending_free_count(), 1);
    assert_eq!(lv.free_count(), 0, "未确认前不可复用");

    lv.promote_pending_free();
    assert_eq!(lv.pending_free_count(), 0);
    assert_eq!(lv.free_count(), 1);
    assert_eq!(lv.pop_free_chunk(), Some(key));
}

#[test]
fn drain_free_of_file_and_forget_block() {
    let mut lv = ChunkLiveness::new();
    lv.on_page_alloc(pid(1, 0, 0), 1);
    lv.stage_pending_free(PageKey {
        file_id: 0,
        chunk_idx: 0,
    });
    lv.stage_pending_free(PageKey {
        file_id: 0,
        chunk_idx: 1,
    });
    lv.stage_pending_free(PageKey {
        file_id: 1,
        chunk_idx: 2,
    });
    lv.promote_pending_free();

    let of0 = lv.drain_free_chunks_of_file(0);
    assert_eq!(of0.len(), 2);
    assert_eq!(lv.free_count(), 1, "file 1 的 free 保留");

    lv.on_page_dead(pid(1, 0, 0));
    assert!(lv.block_fully_free(1));
    lv.forget_block(1);
    assert_eq!(
        lv.live_pages(PageKey {
            file_id: 1,
            chunk_idx: 0
        }),
        0
    );
}

/// 成员索引与 Vec 保持一致: 去重/前缀 promote/pop/drain 后不漂移.
#[test]
fn membership_sets_stay_consistent() {
    let mut lv = ChunkLiveness::new();
    let a = PageKey {
        file_id: 0,
        chunk_idx: 3,
    };
    let b = PageKey {
        file_id: 0,
        chunk_idx: 4,
    };
    // 让两个 chunk 出现在 live 数组里 (collect_dead_chunks 会遍历)
    lv.on_page_alloc(pid(0, 3, 0), 1);
    lv.on_page_dead(pid(0, 3, 0));
    lv.on_page_alloc(pid(0, 4, 0), 1);
    lv.on_page_dead(pid(0, 4, 0));

    lv.stage_pending_free(a);
    lv.stage_pending_free(a);
    lv.stage_pending_free(b);
    assert_eq!(lv.pending_free_len(), 2, "去重");
    assert!(
        !lv.collect_dead_chunks(&|_| false).contains(&a),
        "pending 成员被排除"
    );

    lv.promote_pending_free_prefix(1);
    assert_eq!(lv.pending_free_len(), 1);
    assert_eq!(lv.free_count(), 1);

    lv.promote_pending_free();
    assert_eq!(lv.free_count(), 2);
    assert!(
        !lv.collect_dead_chunks(&|_| false).contains(&a),
        "free 成员被排除"
    );

    let popped = lv.pop_free_chunk().expect("free chunk");
    assert_eq!(lv.free_count(), 1);
    assert!(
        lv.collect_dead_chunks(&|_| false).contains(&popped),
        "pop 后成员索引已清除"
    );

    let drained = lv.drain_free_chunks_of_file(0);
    assert_eq!(drained.len(), 1);
    assert_eq!(lv.free_count(), 0);
    assert!(
        lv.collect_dead_chunks(&|_| false).contains(&a),
        "drain 后成员索引已清除"
    );
}
