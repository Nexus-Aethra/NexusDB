use std::io;

use crate::pager::{
    BLOCK_DRAIN_ACTIVE_THRESHOLD, CompactLayout, CompactReadDone, CompactWriteJob, Pager, gc_debug,
    parse_page_vpid,
};
use crate::types::{PageKey, PidLocation};

impl Pager {
    /// ⭐ G2 阶段 2 (同步, 收割读完成后): 组装写作业.
    ///
    /// 判活布局 (`CompactLayout`) 已在 `start_compact` 时由一次 meta 扫描得到;
    /// 读协程只读 `layout.src_live` 的 16KB 活页. 这里不再扫 meta、不再读
    /// 整 1MB src chunk. CAS 仍在阶段 3 逐 vpid 复核.
    pub fn analyze_compact_read(&mut self, done: CompactReadDone) -> Option<CompactWriteJob> {
        let CompactReadDone {
            dst,
            src,
            dst_fresh,
            layout,
            items,
        } = done;
        let src_pages = match items {
            Ok(v) => v,
            Err(_) => {
                self.compact_inflight = false;
                return None; // 读失败: 无副作用, 下轮重试
            }
        };
        let CompactLayout {
            src_live,
            dst_alive,
            page_size,
        } = layout;
        if src_pages.len() != src_live.len() {
            self.compact_inflight = false;
            return None; // 防御: 读回页数与布局不一致
        }
        // ⭐ 排查日志 (NLOG_GC_DEBUG=1): header 候选法与 meta SoT 的差异.
        if gc_debug() {
            for ((vpid, _, slot), (_, bytes)) in src_live.iter().zip(&src_pages) {
                let header_says_alive = parse_page_vpid(bytes, 0).is_some_and(|hv| hv == *vpid);
                if !header_says_alive {
                    eprintln!(
                        "[GC_DEBUG] src {:?} slot {} vpid {} alive-in-meta but header disagrees (page_type={}) — old logic would DROP it",
                        src, slot, vpid, bytes[4]
                    );
                }
            }
        }
        if src_live.is_empty() {
            // src 已全死 (并发 COW 减到位): 直接延迟释放, 无需写盘
            self.compact_inflight = false;
            self.chunk_list.invalidate(&src.into());
            self.liveness.stage_pending_free(src);
            self.meta_flush_due = true; // 推动 meta 确认 → promote
            return None;
        }
        // dst 死槽 = 布局中未被活页占用的槽 (fresh dst 天然全死槽)
        let mut dead_slots: Vec<u16> = Vec::new();
        for (i, alive) in dst_alive.iter().enumerate() {
            if !alive {
                dead_slots.push(i as u16);
            }
        }
        if dead_slots.len() < src_live.len() {
            self.compact_inflight = false;
            return None;
        }
        let mut moves: Vec<(u64, PidLocation, u16)> = Vec::with_capacity(src_live.len());
        let mut out_items: Vec<(u16, Vec<u8>)> = Vec::with_capacity(src_live.len());
        for (((vpid, src_pid, src_slot), dst_slot), (read_slot, bytes)) in
            src_live.into_iter().zip(dead_slots).zip(src_pages)
        {
            debug_assert_eq!(read_slot, src_slot);
            if bytes.len() != page_size {
                self.compact_inflight = false;
                return None;
            }
            out_items.push((dst_slot, bytes));
            moves.push((vpid, src_pid, dst_slot));
        }
        Some(CompactWriteJob {
            dst,
            src,
            dst_fresh,
            items: out_items,
            moves,
            dir: self.block_dir.clone(),
            io: self.io.clone(),
        })
    }

    /// ⭐ G2 阶段 3 (同步, 收割写完成后): CAS 提交.
    ///
    /// 逐 vpid 校验 `meta 仍指向 src_pid` 才改写 (防回滚 IO 期间的并发 COW 写);
    /// miss 跳过 (页已死, live 已由 COW 路径递减). 提交后 src 入延迟释放,
    /// meta window 确认后才可复用 (data→meta 顺序同构).
    pub fn complete_compact(
        &mut self,
        dst: PageKey,
        src: PageKey,
        moves: Vec<(u64, PidLocation, u16)>,
        result: io::Result<()>,
    ) {
        self.compact_inflight = false;
        if result.is_err() {
            return; // A 死槽半写无害 (meta 未指向), 下轮重试
        }
        let mut migrated = 0usize;
        for (vpid, src_pid, dst_slot) in moves {
            // CAS: IO 期间被用户 COW 覆盖的页跳过
            if self.meta.read(vpid) != Some(src_pid) {
                continue;
            }
            let dst_pid = PidLocation {
                file_id: dst.file_id,
                chunk_idx: dst.chunk_idx,
                page_idx: dst_slot,
                flags: src_pid.flags(), // 保留原 flags (不改变页状态语义)
            };
            self.meta.write(vpid, dst_pid);
            self.liveness.on_page_dead(src_pid);
            self.liveness.on_page_alloc(dst_pid, vpid);
            migrated += 1;
        }
        // 旧缓存副本失效: dst 缺迁入页, src 即将释放
        self.chunk_list.invalidate(&dst.into());
        self.chunk_list.invalidate(&src.into());
        if self.liveness.live_pages(src) == 0 {
            self.liveness.stage_pending_free(src);
        }
        if migrated > 0 || self.meta.dirty_count() > 0 {
            self.meta_flush_due = true;
        }
        // ⭐ B-drain: chunk compact 完成后验收 — 无在进行目标时,
        // 全扫 block_active (“最小堆”惰性实现) 选活跃度最低的半空 block
        // 进入排空模式 (排除 active/bump/META file).
        if self.drain_block_target.is_none() {
            let (cur_file, _, _) = self.pid_alloc.current();
            let bump_file = self.pid_bump_next.0;
            let active_files: std::collections::HashSet<u32> = self
                .pid_alloc
                .active_chunks()
                .into_iter()
                .map(|(file_id, _)| file_id)
                .collect();
            self.drain_block_target =
                self.liveness
                    .pick_block_drain_candidate(BLOCK_DRAIN_ACTIVE_THRESHOLD, &|file| {
                        file == cur_file
                            || file == bump_file
                            || file == 0
                            || active_files.contains(&file)
                    });
        }
    }
}
