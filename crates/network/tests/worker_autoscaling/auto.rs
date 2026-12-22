use super::*;

fn run_auto_scale() {
    let (mgr, tmp) = open_mgr();
    let cfg = base_cfg(&mgr);
    let scale = WorkerScaleConfig {
        auto: true,
        min_workers: 1,
        max_workers: 3,
        high_watermark: 2,
        low_watermark: 0,
        pending_high_watermark: 0,
        scale_up_window_ms: 20,
        scale_down_idle_ms: 40,
        cooldown_ms: 20,
        tick_ms: 10,
        adaptive_lb: true,
    };
    let pool = SharedWorkerPool::new_with_scale(&cfg, 0, scale).expect("shared pool");
    drop(cfg);
    assert_eq!(pool.metrics().active_workers, 1);

    let mut server_cfg = base_cfg(&mgr);
    server_cfg.shared_workers = Some(pool.clone());
    let server = NetworkServer::start(server_cfg).expect("start server");
    let addr = server.local_addr();
    let env = PoolEnv::new(vec![server], pool.clone(), mgr, tmp);

    // 2 条连接落在 1 个 worker 上达到高水位 (2/1) → 自动扩到 2
    let mut conns = Vec::new();
    for _ in 0..2 {
        let s = TcpStream::connect(addr).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        conns.push(s);
    }
    assert!(
        wait_until(2000, || pool.metrics().total_conns == 2),
        "2 connections should be accepted, metrics={:?}",
        pool.metrics()
    );
    assert!(
        wait_until(3000, || pool.metrics().active_workers >= 2),
        "auto scaler should scale up to 2, metrics={:?}",
        pool.metrics()
    );
    assert_eq!(wait_worker_count(2, 2000), 2);

    // 再开 4 条 → 6/2 = 3 >= 高水位 2 → 扩到 max=3
    for _ in 0..4 {
        let s = TcpStream::connect(addr).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        conns.push(s);
    }
    assert!(
        wait_until(2000, || pool.metrics().total_conns == 6),
        "6 connections should be accepted, metrics={:?}",
        pool.metrics()
    );
    assert!(
        wait_until(3000, || pool.metrics().active_workers == 3),
        "auto scaler should scale to max 3, metrics={:?}",
        pool.metrics()
    );
    assert_eq!(wait_worker_count(3, 2000), 3);
    assert_eq!(
        pool.metrics().active_workers,
        3,
        "must not exceed max_workers"
    );

    resp_set_get_stream(&mut conns[0], b"auto", b"ok");

    // 断开全部连接 → 空闲 worker 自动缩回 min=1
    drop(conns);
    assert!(
        wait_until(2000, || pool.metrics().total_conns == 0),
        "connections should close, metrics={:?}",
        pool.metrics()
    );
    assert!(
        wait_until(4000, || pool.metrics().active_workers == 1),
        "auto scaler should scale idle workers down to 1, metrics={:?}",
        pool.metrics()
    );
    assert_eq!(wait_worker_count(1, 2000), 1);
    let m = pool.metrics();
    assert!(m.scale_ups >= 2, "expected >=2 scale ups, metrics={m:?}");
    assert!(
        m.scale_downs >= 2,
        "expected >=2 scale downs, metrics={m:?}"
    );

    // 缩容后仍可服务
    resp_set_get(addr);

    drop(pool);
    drop(env);
    assert_eq!(
        wait_worker_count(0, 2000),
        0,
        "workers should terminate after pool drop"
    );
}

#[test]
fn auto_scaling_epoll_and_coro() {
    let _guard = lock();
    let _mode = ModeEnv::set(false);
    run_auto_scale();
    drop(_mode);
    let _mode = ModeEnv::set(true);
    run_auto_scale();
}
