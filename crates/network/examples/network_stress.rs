//! Network-layer stress test: 多 client 通过 TCP 走完整 NetworkServer + ShardManager.
//!
//! **拓扑**: 1 acceptor + N workers (epoll) + M shards (io_uring)
//!
//! **用法**:
//! ```bash
//! RUST_MIN_STACK=67108864 cargo run --release --example network_stress -- [ops] [conns] [shards] [workers]
//! # 默认: 5000 ops × 6 conns, 6 shards, 2 workers
//! ```

use std::env;
use std::sync::Arc;
use std::time::Instant;

use network::protocol::{BinaryProtocol, DecodeOutcome, Protocol, Request, Response};
use network::{NetworkServer, NetworkServerConfig};
use shard_manager::{ShardManager, ShardManagerOptions};
use storage::{IoBackend, IoBackendConfig};

#[path = "network_stress/phase1.rs"]
mod phase1;
#[path = "network_stress/phase2.rs"]
mod phase2;
#[path = "network_stress/phase3.rs"]
mod phase3;
#[path = "network_stress/phase4.rs"]
mod phase4;

const NUM_SHARDS: usize = 6;
const VALUE_LEN: usize = 32;
const DEFAULT_OPS_PHASE2: usize = 5000;

fn env_or<T: std::str::FromStr>(name: &str, default: T) -> T {
    std::env::var(name)
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(default)
}

fn encode_request(req_id: u64, req: &Request) -> Vec<u8> {
    BinaryProtocol::new().encode_request(req_id, req)
}

fn decode_response(buf: &[u8]) -> Result<(u64, Response), Box<dyn std::error::Error>> {
    if buf.len() < 12 {
        return Err("frame too short".into());
    }
    let req_id = u64::from_be_bytes(buf[4..12].try_into().unwrap());
    match BinaryProtocol::new().decode_response(buf)? {
        DecodeOutcome::Complete { value, .. } => Ok((req_id, value)),
        DecodeOutcome::NeedMore => Err("incomplete".into()),
    }
}
fn main() {
    let args: Vec<String> = env::args().collect();
    let ops_phase2: usize = args
        .get(1)
        .and_then(|s| s.parse().ok())
        .unwrap_or(DEFAULT_OPS_PHASE2);
    let num_clients: usize = args
        .get(2)
        .and_then(|s| s.parse().ok())
        .unwrap_or(NUM_SHARDS);
    let num_shards: usize = args
        .get(3)
        .and_then(|s| s.parse().ok())
        .unwrap_or(NUM_SHARDS);
    let num_workers: usize = args.get(4).and_then(|s| s.parse().ok()).unwrap_or(2);
    // pipeline 深度: 每个连接同时 in-flight 的请求数 (1 = ping-pong)
    let pipeline: usize = args.get(5).and_then(|s| s.parse().ok()).unwrap_or(1).max(1);
    let _ = env_or::<u64>("RUST_LOG", 0);

    println!(
        "=== NexusDB 网络层 stress: 1 acceptor + {num_workers} workers + {num_shards} shards ==="
    );
    println!("topology: acceptor=1, workers={num_workers}, shards={num_shards}");
    println!("clients (TCP conn): {num_clients}, pipeline depth: {pipeline}");
    println!("ops/phase-2: {ops_phase2}");
    println!("phase 2 total ops: {}", ops_phase2 * num_clients);
    println!();

    let tmp = tempfile::tempdir().expect("create tempdir");
    let opts = ShardManagerOptions {
        num_shards,
        block_root: tmp.path().to_path_buf(),
        create_if_missing: true,
        io_backend: IoBackend::IoUring,
        io_config: IoBackendConfig::default(),
        chunk_cache_size: 16,
        // ⭐ 必须有 >= num_workers 的 reply bus, 否则多 worker 的 worker_id 取模碰撞
        // (worker_id % buses.len()) 导致两个 worker 抢同一 bus, 回包路由错乱/卡住.
        reply_bus_count: Some(num_workers.max(num_shards)),
        wal_mode: Default::default(),
        page_size: 16384,
    };

    println!("[setup] opening ShardManager with {num_shards} shards...");
    let setup_start = Instant::now();
    let mgr = Arc::new(ShardManager::open(opts).expect("open"));
    mgr.create_db("bench").expect("create db");
    mgr.create_table("bench", "kv").expect("create table");
    println!(
        "[setup] ShardManager in {:.3}s",
        setup_start.elapsed().as_secs_f64()
    );

    // 启动 NetworkServer (1 acceptor + num_workers workers)
    println!("[setup] starting NetworkServer with {num_workers} workers...");
    let net_start = Instant::now();
    let server = NetworkServer::start(NetworkServerConfig {
        listen_addr: "127.0.0.1:0".parse().unwrap(),
        shard_manager: mgr.clone(),
        worker_count: num_workers,
        default_db: "bench".to_string(),
        default_table: "kv".to_string(),
        inbox_capacity: 128,
        protocol: network::ProtocolKind::Binary,
        limits: network::KvLimits::default(),
        auth_password: None,
        worker_id_base: 0,
        sql_shared: network::new_sql_shared(),
        tls_config: None,
        shared_workers: None,
    })
    .expect("NetworkServer::start");
    let addr = server.local_addr();
    println!(
        "[setup] NetworkServer in {:.3}s listening on {addr}",
        net_start.elapsed().as_secs_f64()
    );
    println!();
    phase1::run(addr, num_clients);
    let phase2 = phase2::run(addr, num_clients, ops_phase2, pipeline);
    let ops_per_sec = phase2.ops_per_sec;
    let errs = phase2.errs;
    let agg_lats = phase2.agg_lats;
    let verify_keys = phase3::run(addr, num_clients);
    let verify_errors = phase4::run(addr, num_clients, verify_keys.clone());

    println!("=== Benchmark ===");
    println!(
        "topology: acceptor=1, workers={num_workers}, shards={num_shards}, conns={num_clients}"
    );
    println!("phase 2 ops/sec: {:.0}", ops_per_sec);
    println!("phase 2 errors: {errs}");

    // 延迟百分位统计
    {
        let lats = agg_lats.lock().unwrap();
        let mut put_lats: Vec<f64> = lats
            .iter()
            .filter(|(op, _)| *op == 0)
            .map(|(_, d)| *d)
            .collect();
        let mut get_lats: Vec<f64> = lats
            .iter()
            .filter(|(op, _)| *op == 1)
            .map(|(_, d)| *d)
            .collect();
        let mut del_lats: Vec<f64> = lats
            .iter()
            .filter(|(op, _)| *op == 2)
            .map(|(_, d)| *d)
            .collect();
        let pct = |v: &mut Vec<f64>, p: f64| -> f64 {
            if v.is_empty() {
                return 0.0;
            }
            v.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
            let idx = ((v.len() as f64) * (p / 100.0)) as usize;
            v[idx.min(v.len() - 1)]
        };
        println!(
            "put latency:    p50={:.3}ms p99={:.3}ms p999={:.3}ms",
            pct(&mut put_lats, 50.0) * 1000.0,
            pct(&mut put_lats, 99.0) * 1000.0,
            pct(&mut put_lats, 99.9) * 1000.0
        );
        println!(
            "get latency:    p50={:.3}ms p99={:.3}ms p999={:.3}ms",
            pct(&mut get_lats, 50.0) * 1000.0,
            pct(&mut get_lats, 99.0) * 1000.0,
            pct(&mut get_lats, 99.9) * 1000.0
        );
        println!(
            "delete latency: p50={:.3}ms p99={:.3}ms p999={:.3}ms",
            pct(&mut del_lats, 50.0) * 1000.0,
            pct(&mut del_lats, 99.0) * 1000.0,
            pct(&mut del_lats, 99.9) * 1000.0
        );
    }

    println!("verify errors: {verify_errors} / {}", verify_keys.len());
    if verify_errors == 0 && errs == 0 {
        println!("[PASS] correctness OK");
    } else {
        println!("[FAIL] errors present");
    }

    server.shutdown().expect("shutdown server");
    if let Ok(mgr) = Arc::try_unwrap(mgr) {
        mgr.close().expect("close mgr");
    }
    println!();
    println!("[teardown] data dir: {}", tmp.path().display());
}
