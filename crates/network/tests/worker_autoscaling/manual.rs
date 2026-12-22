use super::*;

fn run_manual_scale() {
    let (mgr, tmp) = open_mgr();
    let cfg = base_cfg(&mgr);
    let scale = WorkerScaleConfig {
        auto: false,
        min_workers: 1,
        max_workers: 4,
        tick_ms: 10,
        adaptive_lb: true,
        ..Default::default()
    };
    let pool = SharedWorkerPool::new_with_scale(&cfg, 0, scale).expect("shared pool");
    drop(cfg);
    assert_eq!(pool.worker_count(), 1);
    assert_eq!(pool.metrics().active_workers, 1);
    assert_eq!(wait_worker_count(1, 2000), 1);

    let mut server_cfg = base_cfg(&mgr);
    server_cfg.shared_workers = Some(pool.clone());
    let server = NetworkServer::start(server_cfg).expect("start server");
    let addr = server.local_addr();
    let env = PoolEnv::new(vec![server], pool.clone(), mgr, tmp);

    // 初始可服务
    resp_set_get(addr);

    // 手动扩容 2 个
    assert_eq!(pool.scale_up(2).expect("scale up"), 2);
    assert_eq!(pool.worker_count(), 3);
    assert_eq!(wait_worker_count(3, 2000), 3);
    assert_eq!(pool.metrics().active_workers, 3);
    assert_eq!(pool.metrics().max_workers, 4);

    // 6 条长连接应经 least-loaded 分发到多个 worker
    let mut conns = Vec::new();
    for _ in 0..6 {
        let s = TcpStream::connect(addr).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        conns.push(s);
    }
    assert!(
        wait_until(2000, || pool.metrics().total_conns == 6),
        "6 connections should be accepted, metrics={:?}",
        pool.metrics()
    );
    let m = pool.metrics();
    let used = m.workers.iter().filter(|w| w.accepted_total > 0).count();
    assert!(
        used >= 2,
        "least-loaded dispatch should use multiple workers, metrics={m:?}"
    );
    for (i, s) in conns.iter_mut().enumerate() {
        let key = format!("mk{i}");
        let val = format!("mv{i}");
        resp_set_get_stream(s, key.as_bytes(), val.as_bytes());
    }

    // 关闭所有连接 → 回收空闲 worker
    drop(conns);
    assert!(
        wait_until(2000, || pool.metrics().total_conns == 0),
        "connections should close, metrics={:?}",
        pool.metrics()
    );
    assert!(pool.scale_down_idle(), "should stop one idle worker");
    assert_eq!(wait_worker_count(2, 2000), 2);
    assert_eq!(pool.worker_count(), 2);
    assert!(pool.scale_down_idle(), "should stop second idle worker");
    assert_eq!(wait_worker_count(1, 2000), 1);
    assert_eq!(pool.worker_count(), 1);
    assert!(
        !pool.scale_down_idle(),
        "must not scale below min_workers=1"
    );
    let m = pool.metrics();
    assert_eq!(m.scale_ups, 2, "manual scale up count");
    assert_eq!(m.scale_downs, 2, "manual scale down count");
    let mgr = env.mgr.as_ref().unwrap();
    assert!(
        mgr.reply_bus_set.get(1).is_retired(),
        "stopped worker reply bus must be retired"
    );
    assert!(
        !mgr.reply_bus_set.get(0).is_retired(),
        "active worker reply bus stays active"
    );

    // 缩容后服务仍正常
    resp_set_get(addr);
    assert!(
        wait_until(2000, || pool.metrics().total_conns == 0),
        "smoke conn should close, metrics={:?}",
        pool.metrics()
    );

    // 槽位复用: 再次扩容复用 worker-1, generation 递增, 仍可正常服务
    assert_eq!(pool.scale_up(1).expect("scale up reused slot"), 1);
    assert_eq!(wait_worker_count(2, 2000), 2);
    let m = pool.metrics();
    assert!(
        m.workers
            .iter()
            .any(|w| w.worker_id == 1 && w.generation == 2),
        "reused slot should bump generation, metrics={m:?}"
    );
    assert!(
        !env.mgr.as_ref().unwrap().reply_bus_set.get(1).is_retired(),
        "reused slot reply bus must be reactivated"
    );
    resp_set_get(addr);
    assert!(
        wait_until(2000, || pool.metrics().total_conns == 0),
        "smoke conn should close, metrics={:?}",
        pool.metrics()
    );
    assert!(pool.scale_down_idle(), "reused idle worker should stop");
    assert_eq!(wait_worker_count(1, 2000), 1);
    let m = pool.metrics();
    assert_eq!(m.scale_ups, 3, "manual scale up count");
    assert_eq!(m.scale_downs, 3, "manual scale down count");

    drop(pool);
    drop(env);
    assert_eq!(
        wait_worker_count(0, 2000),
        0,
        "workers should terminate after pool drop"
    );
}

#[test]
fn manual_scaling_epoll_and_coro() {
    let _guard = lock();
    let _mode = ModeEnv::set(false);
    run_manual_scale();
    drop(_mode);
    let _mode = ModeEnv::set(true);
    run_manual_scale();
}
