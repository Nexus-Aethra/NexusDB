use super::*;
use crate::types::{PID_ALIVE, PidLocation};

fn pid(b: u8) -> PidLocation {
    PidLocation::from_bytes(&[b, 0, 0, 0, 0, 0, 0, PID_ALIVE])
}

#[test]
fn basic_open_close() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("page.mate");
    let _cache = MetaCache::open(&path).unwrap();
}

#[test]
fn read_unallocated_returns_none() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("page.mate");
    std::fs::File::create(&path).unwrap();
    let mut cache = MetaCache::open(&path).unwrap();
    assert!(cache.read(0).is_none());
    assert!(cache.read(1000).is_none());
}

/// 全零 slot read 返回 None (v3: 数组保留全零槽, flags==0 过滤).
#[test]
fn zero_slot_reads_none() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("page.mate");
    use std::io::Write;
    let mut f = std::fs::File::create(&path).unwrap();
    f.write_all(&[0u8; 16]).unwrap();
    f.sync_all().unwrap();
    drop(f);

    let mut cache = MetaCache::open(&path).unwrap();
    assert_eq!(cache.len(), 2, "全零 slot 计入水位");
    assert!(cache.read(0).is_none());
    assert!(cache.read(1).is_none());
    assert!(!cache.contains(0));
}

/// take → complete(Ok) 状态机: dirty 清空, in-flight 清空.
#[test]
fn snapshot_take_complete_ok() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("page.mate");
    let mut cache = MetaCache::open(&path).unwrap();

    cache.write(3, pid(7));
    assert_eq!(cache.dirty_count(), 1);

    let snaps = cache.take_dirty_subrange_snapshots();
    assert_eq!(snaps.len(), 1);
    assert_eq!(snaps[0].window, 0);
    assert_eq!(snaps[0].bytes.len(), 4 * 8, "末窗截断到水位 (vpid 0..=3)");
    assert_eq!(cache.dirty_count(), 0, "take 清 dirty");
    assert!(cache.has_unflushed(), "in-flight 计入未确认");

    // in-flight 期间再 take 应为空 (去重)
    assert!(cache.take_dirty_subrange_snapshots().is_empty());

    cache.complete_subrange_flush(0, 0, 1, true);
    assert!(!cache.has_unflushed());
}

/// complete(Err) 重标 dirty, 下轮重取.
#[test]
fn snapshot_complete_err_requeues() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("page.mate");
    let mut cache = MetaCache::open(&path).unwrap();

    cache.write(0, pid(1));
    let snaps = cache.take_dirty_subrange_snapshots();
    assert_eq!(snaps.len(), 1);

    cache.complete_subrange_flush(0, 0, 1, false);
    assert_eq!(cache.dirty_count(), 1, "失败重标 dirty");
    assert!(!cache.take_dirty_subrange_snapshots().is_empty(), "可重取");
}

/// in-flight 期间新 write 重标 dirty, complete 后还能取到新快照.
#[test]
fn write_during_in_flight_marks_dirty_again() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("page.mate");
    let mut cache = MetaCache::open(&path).unwrap();

    cache.write(0, pid(1));
    let _ = cache.take_dirty_subrange_snapshots();
    cache.write(1, pid(2)); // 同 window, in-flight 中
    assert_eq!(cache.dirty_count(), 1);
    assert!(
        cache.take_dirty_subrange_snapshots().is_empty(),
        "in-flight 去重"
    );

    cache.complete_subrange_flush(0, 0, 1, true);
    let snaps = cache.take_dirty_subrange_snapshots();
    assert_eq!(snaps.len(), 1, "complete 后可取新快照");
    assert_eq!(snaps[0].bytes.len(), 2 * 8);
}

/// 跨 window 边界懒扩容: vpid = SLOTS_PER_WINDOW 落在 window 1.
#[test]
fn cross_window_boundary_lazy_grow() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("page.mate");
    let mut cache = MetaCache::open(&path).unwrap();

    cache.write(SLOTS_PER_WINDOW as u64, pid(9));
    assert_eq!(cache.dirty_count(), 1);
    let snaps = cache.take_dirty_subrange_snapshots();
    assert_eq!(snaps.len(), 1);
    assert_eq!(snaps[0].window, 1, "vpid=128K 落在 window 1");
    assert_eq!(snaps[0].bytes.len(), 8, "window 1 只有 1 个 slot");
}
