use super::*;
use storage::meta_cache::SUB_SLOTS;

/// Make a page.mate file with valid PidLocation entries (flags=PID_ALIVE).
pub(super) fn make_mate_file(tmp: &tempfile::TempDir, total_vpids: u64) -> std::path::PathBuf {
    let path = tmp.path().join("page.mate");
    let mut f = std::fs::File::create(&path).unwrap();
    for i in 0..total_vpids {
        let pid_bytes: [u8; 8] = [
            (i & 0xFF) as u8,
            ((i >> 8) & 0xFF) as u8,
            0,
            0,
            0,
            (i & 0xFF) as u8,
            0,
            PID_ALIVE,
        ];
        f.write_all(&pid_bytes).unwrap();
    }
    f.sync_all().unwrap();
    path
}

/// Make a zero-filled page.mate file. Used by tests that verify unallocated slot behavior.
pub(super) fn make_mate_file_zeros(
    tmp: &tempfile::TempDir,
    total_vpids: u64,
) -> std::path::PathBuf {
    let path = tmp.path().join("page.mate");
    let mut f = std::fs::File::create(&path).unwrap();
    let total_bytes = (total_vpids as usize) * 8;
    f.write_all(&vec![0u8; total_bytes]).unwrap();
    f.sync_all().unwrap();
    path
}

pub(super) fn varied_pid(i: u64) -> storage::PidLocation {
    storage::PidLocation {
        file_id: (i % 7) as u32,
        chunk_idx: (i % 251) as u8,
        page_idx: (i % 65536) as u16,
        // 混入 flags=0 未分配槽, 覆盖零值布局
        flags: if i.is_multiple_of(13) {
            0
        } else {
            storage::PID_ALIVE
        },
    }
}

pub(super) fn fill_window(cache: &mut MetaCache, w: u64) {
    let spw = storage::meta_cache::SLOTS_PER_WINDOW as u64;
    for i in (w * spw)..((w + 1) * spw) {
        cache.write(i, varied_pid(i));
    }
}

/// 标量参考: window 内 [sub_start, sub_start+sub_len) 子区的槽字节.
/// 注意: 必须复刻测试里对 3 个 hot 槽的覆写 (sub 5/6/9 各覆写第 0/1/2 槽).
pub(super) fn scalar_subrange_bytes(w: u64, sub_start: usize, sub_len: usize) -> Vec<u8> {
    let spw = storage::meta_cache::SLOTS_PER_WINDOW;
    let s = w as usize * spw + sub_start * SUB_SLOTS;
    let e = s + sub_len * SUB_SLOTS;
    let slot_at = |vpid: usize| -> storage::PidLocation {
        if vpid == 5 * SUB_SLOTS {
            varied_pid(77_000)
        } else if vpid == 6 * SUB_SLOTS + 1 {
            varied_pid(77_001)
        } else if vpid == 9 * SUB_SLOTS + 2 {
            varied_pid(77_002)
        } else {
            varied_pid(vpid as u64)
        }
    };
    (s..e).flat_map(|vpid| slot_at(vpid).to_bytes()).collect()
}
