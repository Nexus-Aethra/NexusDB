use super::*;
use crate::types::{CHUNK_SIZE, IoBackend, IoBackendConfig};
use std::path::{Path, PathBuf};
use tempfile::tempdir;

/// StdFs backend 端到端: 写 1MB chunk, 读回, 校验内容.
#[test]
fn stdfs_backend_roundtrip() {
    let tmp = tempdir().unwrap();
    let path = tmp.path().join("000001.block");
    let backend = StdFsBackend;

    let rt = scheduler::SchedHandle::new(scheduler::Scheduler::new());
    rt.set_current();

    // 写一段 1MB 字节
    let mut data = vec![0u8; CHUNK_SIZE];
    for (i, byte) in data.iter_mut().enumerate() {
        *byte = (i % 251) as u8;
    }

    let h = scheduler::spawn_on(&rt, async move {
        backend.write_chunk(&path, 0, &data).await.unwrap();
        // 读回
        let read = backend.read_chunk(&path, 0).await.unwrap();
        assert_eq!(read, data, "readback should match write");

        // offset 写
        let half = vec![0xABu8; CHUNK_SIZE];
        backend
            .write_chunk(&path, CHUNK_SIZE as u64, &half)
            .await
            .unwrap();
        let read2 = backend.read_chunk(&path, CHUNK_SIZE as u64).await.unwrap();
        assert_eq!(read2, half, "second chunk readback should match");

        // fsync 不报错即可
        backend.fsync(&path).await.unwrap();
    });
    assert!(
        rt.clone().drive_until_idle(10_000),
        "scheduler must drain to idle"
    );
    pollster::block_on(h).unwrap();
}

/// ⭐ IoUring backend 端到端: 在同一 Scheduler 上跑 io_uring async.
#[test]
#[ignore = "需要内核 io_uring 支持; 容器/沙箱可能 hang. 用 --ignored 显式跑"]
fn iouring_backend_roundtrip() {
    let tmp = tempdir().unwrap();
    let path = tmp.path().join("000001.block");

    let rt = scheduler::SchedHandle::new(scheduler::Scheduler::new());
    rt.set_current();

    let mut data = vec![0u8; CHUNK_SIZE];
    for (i, byte) in data.iter_mut().enumerate() {
        *byte = (i % 251) as u8;
    }

    let backend = IoUringBackend::default();
    let h = scheduler::spawn_on(&rt, async move {
        backend.write_chunk(&path, 0, &data).await.unwrap();
        // 读回
        let read = backend.read_chunk(&path, 0).await.unwrap();
        assert_eq!(read, data, "io_uring readback should match write");

        // offset 写
        let half = vec![0xCDu8; CHUNK_SIZE / 2];
        backend
            .write_chunk(&path, CHUNK_SIZE as u64, &half)
            .await
            .unwrap();
        let read2 = backend.read_chunk(&path, CHUNK_SIZE as u64).await.unwrap();
        assert_eq!(read2, half, "io_uring second chunk should match");
    });
    assert!(
        rt.clone().drive_until_idle(10_000),
        "scheduler must drain to idle"
    );
    pollster::block_on(h).unwrap();
}

/// ⭐ T18a: IoUring backend 使用 `IOSQE_FIXED_FILE` 的端到端测试.
///
/// 验证 `use_fixed_file=true` 时, FdPool + read_fixed/write_fixed/fsync_fixed
/// 正常工作. 与 `iouring_backend_roundtrip` 的区别: 显式构造 IoUringBackend
/// 使用 `IoBackendConfig { use_fixed_file: true, .. }`.
#[test]
#[ignore = "需要内核 io_uring 支持; 容器/沙箱可能 hang. 用 --ignored 显式跑"]
fn iouring_backend_fixed_file_roundtrip() {
    let tmp = tempdir().unwrap();
    let path = tmp.path().join("000001.block");

    let rt = scheduler::SchedHandle::new(scheduler::Scheduler::new());
    rt.set_current();

    let mut data = vec![0u8; CHUNK_SIZE];
    for (i, byte) in data.iter_mut().enumerate() {
        *byte = (i % 251) as u8;
    }

    let config = IoBackendConfig {
        backend: IoBackend::IoUring,
        use_fixed_file: true,
        ..Default::default()
    };
    let backend = IoUringBackend::new(config);
    let h = scheduler::spawn_on(&rt, async move {
        // write + fsync fixed
        backend.write_chunk(&path, 0, &data).await.unwrap();
        // read fixed
        let read = backend.read_chunk(&path, 0).await.unwrap();
        assert_eq!(read, data, "fixed file readback should match write");

        // offset 写
        let half = vec![0xABu8; CHUNK_SIZE / 2];
        backend
            .write_chunk(&path, CHUNK_SIZE as u64, &half)
            .await
            .unwrap();
        let read2 = backend.read_chunk(&path, CHUNK_SIZE as u64).await.unwrap();
        assert_eq!(read2, half, "fixed file second chunk should match");
    });
    assert!(
        rt.clone().drive_until_idle(10_000),
        "scheduler must drain to idle"
    );
    pollster::block_on(h).unwrap();
}

/// ⭐ T18b: IoUring backend 使用固定缓冲区 (ReadFixed/WriteFixed) 的端到端测试.
///
/// 验证 `use_fixed_file=true, use_fixed_buffer=true` 时,
/// RegisteredBufPool + read_fixed_buf/write_fixed_buf 正常工作.
#[test]
#[ignore = "需要内核 io_uring 支持; 容器/沙箱可能 hang. 用 --ignored 显式跑"]
fn iouring_backend_fixed_buf_roundtrip() {
    let tmp = tempdir().unwrap();
    let path = tmp.path().join("000001.block");

    let rt = scheduler::SchedHandle::new(scheduler::Scheduler::new());
    rt.set_current();

    let mut data = vec![0u8; CHUNK_SIZE];
    for (i, byte) in data.iter_mut().enumerate() {
        *byte = (i % 251) as u8;
    }

    let config = IoBackendConfig {
        backend: IoBackend::IoUring,
        use_fixed_file: true,
        use_fixed_buffer: true,
        ..Default::default()
    };
    let backend = IoUringBackend::new(config);
    let h = scheduler::spawn_on(&rt, async move {
        // write + fsync with fixed buffer
        backend.write_chunk(&path, 0, &data).await.unwrap();
        // read with fixed buffer
        let read = backend.read_chunk(&path, 0).await.unwrap();
        assert_eq!(read, data, "fixed buf readback should match write");

        // offset 写
        let half = vec![0xBCu8; CHUNK_SIZE / 2];
        backend
            .write_chunk(&path, CHUNK_SIZE as u64, &half)
            .await
            .unwrap();
        let read2 = backend.read_chunk(&path, CHUNK_SIZE as u64).await.unwrap();
        assert_eq!(read2, half, "fixed buf second chunk should match");
    });
    assert!(
        rt.clone().drive_until_idle(10_000),
        "scheduler must drain to idle"
    );
    pollster::block_on(h).unwrap();
}

/// PagerIo::new 工厂.
#[test]
fn pagerio_factory() {
    let p = PagerIo::new(IoBackendConfig::from(IoBackend::IoUring));
    assert!(p.is_uring());
    assert_eq!(p.name(), "IoUring");

    let p2 = PagerIo::new(IoBackendConfig::from(IoBackend::StdFs));
    assert!(!p2.is_uring());
    assert_eq!(p2.name(), "StdFs");
}

/// block_path 格式.
#[test]
fn block_path_format() {
    let p = PagerIo::StdFs(StdFsBackend);
    let dir = Path::new("/tmp/foo");
    assert_eq!(p.block_path(dir, 0), PathBuf::from("/tmp/foo/000001.block"));
    assert_eq!(p.block_path(dir, 2), PathBuf::from("/tmp/foo/000003.block"));
}

/// ⭐ T18d: IoUring backend 使用 O_DIRECT 的端到端测试.
#[test]
#[ignore = "需要内核 io_uring 支持; 容器/沙箱可能 hang. 用 --ignored 显式跑"]
fn iouring_backend_o_direct_roundtrip() {
    let tmp = tempdir().unwrap();
    let path = tmp.path().join("000001.block");

    let rt = scheduler::SchedHandle::new(scheduler::Scheduler::new());
    rt.set_current();

    let mut data = vec![0u8; CHUNK_SIZE];
    for (i, byte) in data.iter_mut().enumerate() {
        *byte = (i % 251) as u8;
    }

    let config = IoBackendConfig {
        backend: IoBackend::IoUring,
        use_fixed_file: true,
        use_fixed_buffer: false,
        o_direct: true,
        ..Default::default()
    };
    let backend = IoUringBackend::new(config);
    let h = scheduler::spawn_on(&rt, async move {
        // write + fsync with O_DIRECT
        backend.write_chunk(&path, 0, &data).await.unwrap();
        // read with O_DIRECT
        let read = backend.read_chunk(&path, 0).await.unwrap();
        assert_eq!(read, data, "O_DIRECT readback should match write");

        // offset 写
        let half = vec![0xDEu8; CHUNK_SIZE / 2];
        backend
            .write_chunk(&path, CHUNK_SIZE as u64, &half)
            .await
            .unwrap();
        let read2 = backend.read_chunk(&path, CHUNK_SIZE as u64).await.unwrap();
        assert_eq!(read2, half, "O_DIRECT second chunk should match");
    });
    assert!(
        rt.clone().drive_until_idle(10_000),
        "scheduler must drain to idle"
    );
    pollster::block_on(h).unwrap();
}
