use super::*;

fn run_self_owned_manual_scale() {
    let (mgr, tmp) = open_mgr();
    let cfg = base_cfg(&mgr);
    let scale = WorkerScaleConfig {
        auto: false,
        min_workers: 1,
        max_workers: 3,
        tick_ms: 10,
        adaptive_lb: true,
        ..Default::default()
    };
    let server = NetworkServer::start_with_scale(cfg, scale).expect("start self-owned server");
    let addr = server.local_addr();
    resp_set_get(addr);
    assert_eq!(server.scale_up_workers(1).expect("scale up"), 1);
    assert_eq!(server.worker_metrics().active_workers, 2);
    assert_eq!(wait_worker_count(2, 2000), 2);
    resp_set_get(addr);
    assert!(
        wait_until(2000, || server.worker_metrics().total_conns == 0),
        "smoke conn should close, metrics={:?}",
        server.worker_metrics()
    );
    assert!(server.scale_down_idle_worker(), "should stop idle worker");
    assert_eq!(server.worker_metrics().active_workers, 1);
    assert_eq!(wait_worker_count(1, 2000), 1);
    server.shutdown().expect("shutdown server");
    assert_eq!(wait_worker_count(0, 2000), 0);
    drop(mgr);
    drop(tmp);
}

#[test]
fn self_owned_server_scaling_epoll_and_coro() {
    let _guard = lock();
    let _mode = ModeEnv::set(false);
    run_self_owned_manual_scale();
    drop(_mode);
    let _mode = ModeEnv::set(true);
    run_self_owned_manual_scale();
}
