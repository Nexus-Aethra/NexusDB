use crate::pager::{
    COMPACT_LIVE_THRESHOLD, COMPACT_MIN_INTERVAL_MS, CompactLayout, CompactReadJob, Pager,
    next_bump_chunk,
};
use crate::types::{PAGE_SIZE, PageKey, PidLocation, pages_per_chunk_for};

impl Pager {
    /// ⭐ G2 阶段 1 (同步): 选 victim, 构造读作业 (协程读 src+dst chunk 字节).
    ///
    /// 触发条件由 caller 保证 (data backlog == 0); 同时至多 1 个 compact 在飞.
    /// victim 排除: 当前 active chunk / nowchunks 驻留 / write_queue pending /
    /// data in-flight / MetaPage 固定 chunk (file 0, chunk 0).
    pub fn start_compact(&mut self) -> Option<CompactReadJob> {
        if self.compact_inflight {
            return None;
        }
        // ⭐ G5: 节流 — 后台回收对实时性不敏感, 限频避免与前台抢 IO 带宽
        if self.last_compact_time.elapsed().as_millis() < COMPACT_MIN_INTERVAL_MS as u128 {
            return None;
        }
        self.last_compact_time = std::time::Instant::now();
        let (cur_file, cur_chunk, _) = self.pid_alloc.current();
        let mut excluded: std::collections::HashSet<PageKey> =
            self.write_queue.pending_keys().into_iter().collect();
        excluded.extend(self.in_flight.keys().copied());
        excluded.extend(self.nowchunks.resident_keys());
        excluded.insert(PageKey {
            file_id: cur_file,
            chunk_idx: cur_chunk,
        });
        for (file_id, chunk_idx) in self.pid_alloc.active_chunks() {
            excluded.insert(PageKey { file_id, chunk_idx });
        }
        excluded.insert(PageKey {
            file_id: 0,
            chunk_idx: 0,
        }); // META 固定位置

        // ⭐ G4: 顺带收割自然死光的 chunk (COW 减到全死不经 compact 的).
        // 排除未分配区: tuple >= bump 水位的 chunk 从未分配过 (live 数组懒
        // 扩容的 0 项), 误收割会与未来 bump 分配重叠.
        let bump = self.pid_bump_next;
        let dead: Vec<PageKey> = self
            .liveness
            .collect_dead_chunks(&|k| excluded.contains(&k) || (k.file_id, k.chunk_idx) >= bump);
        if !dead.is_empty() {
            for key in dead {
                self.chunk_list.invalidate(&key.into());
                self.liveness.stage_pending_free(key);
            }
            self.meta_flush_due = true; // 推动 meta 确认 → promote
        }

        // ⭐ B-drain: 排空模式优先 — 目标 block 内逐 chunk 迁出
        // (无视 live 阈值: 为腾空整个 block, 中等活度 chunk 也搬).
        // 每轮只迁一个 chunk (状态机分片), 不长占运行时.
        if let Some(f) = self.drain_block_target {
            if self.liveness.block_fully_free(f) {
                // 目标达成: 全死 block 由确认点的 maybe_drop_free_blocks 回收
                self.drain_block_target = None;
            } else if let Some(src) = self
                .liveness
                .pick_src_in_block(f, &|k| excluded.contains(&k))
            {
                let need = self.liveness.live_pages(src) as usize;
                let page_size = self
                    .liveness
                    .chunk_page_size(src)
                    .unwrap_or(PAGE_SIZE as u16) as usize;
                // dst: 优先全局同页大小死槽宿主 (排除目标 block 自身); 无宿主兑底
                // 开 bump 新 chunk (fresh: 磁盘无内容, 所有槽可用)
                let (dst, dst_fresh) =
                    match self.liveness.pick_dst_for_page_size(page_size, need, &|k| {
                        excluded.contains(&k) || k.file_id == f
                    }) {
                        Some(d) => (d, false),
                        None => {
                            let t = self.pid_bump_next;
                            self.pid_bump_next = next_bump_chunk(t.0, t.1);
                            (
                                PageKey {
                                    file_id: t.0,
                                    chunk_idx: t.1,
                                },
                                true,
                            )
                        }
                    };
                let layout = self.scan_compact_layout(src, dst);
                self.compact_inflight = true;
                return Some(CompactReadJob {
                    dst,
                    src,
                    dst_fresh,
                    layout,
                    page_size,
                    dir: self.block_dir.clone(),
                    io: self.io.clone(),
                });
            }
            // src 全被排除 (驻留/在飞): 保留 target 下轮再试, 本轮走普通 pick
        }

        let (dst, src) = self
            .liveness
            .pick_compact_victims(COMPACT_LIVE_THRESHOLD, &|k| excluded.contains(&k))?;
        let page_size = self
            .liveness
            .chunk_page_size(src)
            .unwrap_or(PAGE_SIZE as u16) as usize;
        let layout = self.scan_compact_layout(src, dst);
        self.compact_inflight = true;
        Some(CompactReadJob {
            dst,
            src,
            dst_fresh: false,
            layout,
            page_size,
            dir: self.block_dir.clone(),
            io: self.io.clone(),
        })
    }

    /// ⭐ compact 判活布局: 按 per-chunk vpid 槽索引只扫 src/dst 各 64 槽,
    /// 每个 vpid 点查 meta 复核 (防索引滞后/墓碑); 不再全扫整张 meta.
    fn scan_compact_layout(&self, src: PageKey, dst: PageKey) -> CompactLayout {
        let page_size = self
            .liveness
            .chunk_page_size(src)
            .or_else(|| self.liveness.chunk_page_size(dst))
            .unwrap_or(PAGE_SIZE as u16) as usize;
        let capacity = pages_per_chunk_for(page_size);
        let mut src_live: Vec<(u64, PidLocation, u16)> = Vec::new();
        let mut dst_alive = vec![false; capacity];
        for (key, is_src) in [(src, true), (dst, false)] {
            let Some(slots) = self.liveness.vpid_slots(key) else {
                continue;
            };
            for (slot, &vpid) in slots.iter().enumerate() {
                if vpid == crate::chunk_liveness::ChunkLiveness::EMPTY_VPID {
                    continue;
                }
                let Some(cur) = self.meta.peek(vpid) else {
                    continue; // 墓碑/已释放
                };
                if cur.flags() & crate::types::PID_ALIVE == 0 {
                    continue;
                }
                if cur.file_id() != key.file_id
                    || cur.chunk_idx != key.chunk_idx
                    || cur.page_idx() as usize != slot
                {
                    continue; // 索引滞后: 当前映射已不指向该槽
                }
                if is_src {
                    src_live.push((vpid, cur, slot as u16));
                } else {
                    dst_alive[slot] = true;
                }
            }
        }
        CompactLayout {
            src_live,
            dst_alive,
            page_size,
        }
    }
}
