use super::helpers::make_mate_file;
use super::*;

#[test]
fn read_far_vpid_from_mate_no_miss_path() {
    run_async(async move {
        // v3: 全量缓存, 远端 vpid 直接内存索引 (无 pread miss 路径).
        let tmp = tempfile::tempdir().unwrap();
        let path = make_mate_file(&tmp, 1024 * 1024);

        {
            let f = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
            let pid_bytes = PidLocation::from_bytes(&[1, 0, 0, 0, 2, 3, 0, PID_ALIVE]).to_bytes();
            f.write_at(&pid_bytes, 200_000 * 8).unwrap();
            f.sync_all().unwrap();
        }

        let mut cache = MetaCache::open(&path).unwrap();
        let pid = cache.read(200_000).expect("vpid 200_000 loaded at open");
        assert_eq!(pid.file_id(), 1);
        assert_eq!(pid.chunk_idx(), 2);
        assert_eq!(pid.page_idx(), 3);
        assert_eq!(pid.flags(), PID_ALIVE);
        assert!(cache.contains(200_000));
        assert_eq!(cache.len(), 1024 * 1024, "全量载入");
    });
}

#[test]
fn flush_writes_all_dirty_windows() {
    run_async(async move {
        // 跨 window 的两个 dirty slot, flush 都写回.
        let tmp = tempfile::tempdir().unwrap();
        let path = make_mate_file(&tmp, 1024 * 1024);
        let mut cache = MetaCache::open(&path).unwrap();

        cache.write(
            0,
            PidLocation::from_bytes(&[0, 0, 0, 0, 0, 0, 5, PID_ALIVE]),
        );
        cache.write(
            640_000,
            PidLocation::from_bytes(&[0, 0, 0, 0, 0, 5, 7, PID_ALIVE]),
        );
        assert_eq!(cache.dirty_count(), 2, "两个不同 window dirty");

        cache.flush_dirty().unwrap();

        let mut f = std::fs::File::open(&path).unwrap();
        let mut buf = [0u8; 8];

        f.read_exact(&mut buf).unwrap();
        assert_eq!(buf[6], 5);

        f.seek(std::io::SeekFrom::Start(640_000 * 8)).unwrap();
        let mut buf2 = [0u8; 8];
        f.read_exact(&mut buf2).unwrap();
        assert_eq!(buf2[6], 7);
    });
}

#[test]
fn pids_in_mate_roundtrip_after_open() {
    run_async(async move {
        let tmp = tempfile::tempdir().unwrap();
        let path = make_mate_file(&tmp, 1024);

        {
            let f = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
            for vpid in 0u64..4 {
                let pid = PidLocation::from_bytes(&[
                    vpid as u8,
                    0,
                    0,
                    0,
                    vpid as u8,
                    (vpid * 2) as u8,
                    (vpid * 3) as u8,
                    PID_ALIVE,
                ]);
                let bytes = pid.to_bytes();
                f.write_at(&bytes, vpid * 8).unwrap();
            }
            f.sync_all().unwrap();
        }

        let mut cache = MetaCache::open(&path).unwrap();
        for vpid in 0u64..4 {
            let pid = cache.read(vpid).expect("vpid from mate should load");
            let expected = PidLocation::from_bytes(&[
                vpid as u8,
                0,
                0,
                0,
                vpid as u8,
                (vpid * 2) as u8,
                (vpid * 3) as u8,
                PID_ALIVE,
            ]);
            assert_eq!(pid, expected);
        }
    });
}

#[test]
fn dirty_count_decreases_after_flush_dirty() {
    run_async(async move {
        // 3 个写落在 3 个不同 window → dirty_count = 3, flush 清零.
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("page.mate");
        std::fs::File::create(&path).unwrap();
        let mut cache = MetaCache::open(&path).unwrap();

        let spw = SLOTS_PER_WINDOW as u64;
        cache.write(
            0,
            PidLocation::from_bytes(&[1, 0, 0, 0, 0, 0, 0, PID_ALIVE]),
        );
        cache.write(
            spw,
            PidLocation::from_bytes(&[2, 0, 0, 0, 0, 0, 0, PID_ALIVE]),
        );
        cache.write(
            spw * 2,
            PidLocation::from_bytes(&[3, 0, 0, 0, 0, 0, 0, PID_ALIVE]),
        );
        assert_eq!(cache.dirty_count(), 3);

        cache.flush_dirty().unwrap();
        assert_eq!(cache.dirty_count(), 0, "flush 后 dirty_count 清零");

        // 三个 window 的数据都持久化了
        let f = std::fs::File::open(&path).unwrap();
        for (i, vpid) in [0u64, spw, spw * 2].iter().enumerate() {
            let mut buf = [0u8; 8];
            f.read_exact_at(&mut buf, vpid * 8).unwrap();
            assert_eq!(buf[0], (i + 1) as u8, "window {i} 数据写回");
        }
    });
}

#[test]
fn flush_then_reopen_survives() {
    run_async(async move {
        let tmp = tempfile::tempdir().unwrap();
        let path = make_mate_file(&tmp, 1024);

        let mut cache = MetaCache::open(&path).unwrap();
        let pid = PidLocation::from_bytes(&[7, 7, 7, 7, 7, 7, 7, PID_ALIVE]);
        cache.write(42, pid);
        cache.flush_dirty().unwrap();
        drop(cache);

        let mut cache2 = MetaCache::open(&path).unwrap();
        let got = cache2.read(42).expect("mate 应有 vpid 42 数据");
        assert_eq!(got, pid, "reopen 应读到之前写入的 pid");
    });
}
