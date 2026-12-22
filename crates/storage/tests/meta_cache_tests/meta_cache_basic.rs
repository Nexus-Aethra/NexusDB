use super::helpers::{make_mate_file, make_mate_file_zeros};
use super::*;

#[test]
fn open_loads_full_mate_into_flat_array() {
    // v3: open 整读 page.mate, len = 文件 slot 数 (全量缓存).
    let tmp = tempfile::tempdir().unwrap();
    let path = make_mate_file(&tmp, 1024);
    let cache = MetaCache::open(&path).unwrap();

    assert_eq!(cache.len(), 1024, "v3 open 整读全量 slot");
    assert_eq!(cache.dirty_count(), 0, "open 后无 dirty window");
}

#[test]
fn read_unallocated_returns_none() {
    run_async(async move {
        let tmp = tempfile::tempdir().unwrap();
        let _path = make_mate_file_zeros(&tmp, 1024);
        let mut cache = MetaCache::open(&_path).unwrap();
        assert!(cache.read(0).is_none());
        assert!(cache.read(1000).is_none(), "越界 read → None");
    });
}

#[test]
fn write_then_read_roundtrip_marks_dirty() {
    run_async(async move {
        let tmp = tempfile::tempdir().unwrap();
        let path = make_mate_file(&tmp, 1024);
        let mut cache = MetaCache::open(&path).unwrap();

        let pid = PidLocation::from_bytes(&[0u8, 0, 0, 0, 0, 0, 7, PID_ALIVE]);
        cache.write(0, pid);
        assert_eq!(cache.read(0).expect("written vpid should be visible"), pid);

        // v3: dirty_count = dirty window 数
        assert_eq!(cache.dirty_count(), 1, "write vpid 0 marks window 0 dirty");
        assert!(cache.contains(0));
    });
}

#[test]
fn flush_dirty_pwrites_to_mate_and_clears_dirty() {
    run_async(async move {
        let tmp = tempfile::tempdir().unwrap();
        let path = make_mate_file(&tmp, 1024 * 1024);
        let mut cache = MetaCache::open(&path).unwrap();

        cache.write(
            0,
            PidLocation::from_bytes(&[0, 0, 0, 0, 0, 0, 0, PID_ALIVE]),
        );
        assert_eq!(cache.dirty_count(), 1, "write 应标 dirty window");

        cache.flush_dirty().expect("flush_dirty ok");
        assert_eq!(cache.dirty_count(), 0, "flush 必须清 dirty");

        let mut f = std::fs::File::open(&path).unwrap();
        let mut buf = [0u8; 8];
        f.read_exact(&mut buf).unwrap();
        assert_eq!(buf, [0, 0, 0, 0, 0, 0, 0, PID_ALIVE], "flush 必须写回 mate");
    });
}

#[test]
fn write_to_far_vpid_lazy_grows() {
    run_async(async move {
        // v3: write 越界懒扩容, 中间空洞为全零 (read None).
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("page.mate");
        std::fs::File::create(&path).unwrap();
        let mut cache = MetaCache::open(&path).unwrap();

        let pid = PidLocation::from_bytes(&[0, 0, 0, 0, 0, 5, 0, PID_ALIVE]);
        cache.write(640_000, pid);
        assert_eq!(cache.read(640_000).unwrap(), pid);
        assert_eq!(cache.len(), 640_001, "懒扩容到 vpid+1");
        assert!(cache.read(300_000).is_none(), "空洞 slot → None");
        // 640_000 / 131072 = window 4; 只有该 window dirty
        assert_eq!(cache.dirty_count(), 1, "只标写到的 window");
    });
}

#[test]
fn write_same_vpid_overwrites() {
    run_async(async move {
        let tmp = tempfile::tempdir().unwrap();
        let path = make_mate_file(&tmp, 1024);
        let mut cache = MetaCache::open(&path).unwrap();

        let pid1 = PidLocation::from_bytes(&[1, 0, 0, 0, 1, 0, 0, PID_ALIVE]);
        let pid2 = PidLocation::from_bytes(&[2, 0, 0, 0, 2, 0, 0, PID_ALIVE]);

        cache.write(5, pid1);
        assert_eq!(cache.read(5).unwrap(), pid1);

        cache.write(5, pid2);
        assert_eq!(
            cache.read(5).unwrap(),
            pid2,
            "second write should overwrite"
        );
        assert_eq!(cache.dirty_count(), 1, "同 window 多次 write 只算 1 dirty");
    });
}

#[test]
fn read_after_flush_returns_same_data() {
    run_async(async move {
        let tmp = tempfile::tempdir().unwrap();
        let path = make_mate_file(&tmp, 1024);
        let mut cache = MetaCache::open(&path).unwrap();

        let pid = PidLocation::from_bytes(&[9, 9, 9, 9, 9, 9, 9, PID_ALIVE]);
        cache.write(42, pid);
        cache.flush_dirty().unwrap();

        drop(cache);
        let mut cache2 = MetaCache::open(&path).unwrap();
        assert_eq!(
            cache2.read(42).unwrap(),
            pid,
            "data must survive flush + reopen"
        );
    });
}

#[test]
fn flush_with_no_dirty_windows_is_noop() {
    let tmp = tempfile::tempdir().unwrap();
    let path = make_mate_file_zeros(&tmp, 1024);
    let mut cache = MetaCache::open(&path).unwrap();

    cache.flush_dirty().unwrap();

    let size = std::fs::metadata(&path).unwrap().len();
    assert_eq!(size, 1024 * 8);

    let mut f = std::fs::File::open(&path).unwrap();
    let mut buf = [0u8; 8];
    f.read_exact(&mut buf).unwrap();
    assert_eq!(
        buf, [0u8; 8],
        "mate should remain all zeros after empty flush"
    );
}

#[test]
fn read_unallocated_vpid_returns_none() {
    run_async(async move {
        let tmp = tempfile::tempdir().unwrap();
        let path = make_mate_file_zeros(&tmp, 1024);
        let mut cache = MetaCache::open(&path).unwrap();

        assert!(cache.read(0).is_none());
        assert!(cache.read(100).is_none());
        assert!(cache.read(999_999).is_none());

        let pid = PidLocation::from_bytes(&[1, 0, 0, 0, 0, 0, 0, PID_ALIVE]);
        cache.write(100, pid);
        assert_eq!(cache.read(100).unwrap(), pid);
    });
}

#[test]
fn meta_cache_open_empty_mate_file_does_not_panic() {
    run_async(async move {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("empty.mate");
        std::fs::File::create(&path).unwrap();

        let mut cache = MetaCache::open(&path).unwrap();
        assert!(cache.read(0).is_none());
        cache.write(
            0,
            PidLocation::from_bytes(&[0, 0, 0, 0, 0, 0, 0, PID_ALIVE]),
        );
        assert!(cache.read(0).is_some());
    });
}

#[test]
fn many_overwrites_keeps_dirty_flag() {
    run_async(async move {
        // 连续写同一 vpid 100 次, dirty_count 仍 = 1 (window 粒度不重复计).
        let tmp = tempfile::tempdir().unwrap();
        let path = make_mate_file(&tmp, 1024);
        let mut cache = MetaCache::open(&path).unwrap();
        for i in 0..100 {
            let pid = PidLocation::from_bytes(&[i, 0, 0, 0, 0, 0, 0, PID_ALIVE]);
            cache.write(0, pid);
        }
        assert_eq!(cache.dirty_count(), 1, "同 window 多次 write 只算 1 dirty");
        let pid = PidLocation::from_bytes(&[99, 0, 0, 0, 0, 0, 0, PID_ALIVE]);
        assert_eq!(cache.read(0).unwrap(), pid, "最终值应是第 99 次 write");
    });
}
