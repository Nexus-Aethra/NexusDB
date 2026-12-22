//! RESP (Redis 兼容) 门面 e2e 测试.
//!
//! 原生 TcpStream 手写 RESP2 帧, 走完整链路:
//! client → acceptor → worker (epoll) → shard → reply_bus → worker → client.

use std::io::{Read, Write};
use std::net::TcpStream;
use std::sync::Arc;
use std::time::Duration;

use network::{KvLimits, NetworkServer, NetworkServerConfig, ProtocolKind};
use shard_manager::{BatchOp, BatchResult, ShardManager, ShardManagerOptions};
use storage::row::ColValue;
use storage::schema::{ColType, Column, TableSchema};
use storage::{IoBackend, IoBackendConfig};

fn start_server(auth_password: Option<&str>) -> (NetworkServer, Arc<ShardManager>) {
    let tmp = tempfile::tempdir().expect("tempdir");
    let opts = ShardManagerOptions {
        num_shards: 3,
        block_root: tmp.path().to_path_buf(),
        create_if_missing: true,
        io_backend: IoBackend::StdFs,
        io_config: IoBackendConfig::default(),
        chunk_cache_size: 4,
        reply_bus_count: None,
        wal_mode: Default::default(),
        page_size: 16384,
    };
    let mgr = Arc::new(ShardManager::open(opts).expect("open mgr"));
    mgr.create_db("app").expect("create db");
    mgr.create_table("app", "kv").expect("create table");
    // tempdir 生命周期: 测试进程内泄漏, 进程退出自动清理
    std::mem::forget(tmp);

    let cfg = NetworkServerConfig {
        listen_addr: "127.0.0.1:0".parse().unwrap(),
        shard_manager: mgr.clone(),
        worker_count: 2,
        default_db: "app".to_string(),
        default_table: "kv".to_string(),
        inbox_capacity: 64,
        protocol: ProtocolKind::Resp,
        limits: KvLimits::default(),
        auth_password: auth_password.map(|s| s.to_string()),
        worker_id_base: 0,
        sql_shared: network::new_sql_shared(),
        tls_config: None,
        shared_workers: None,
    };
    let server = NetworkServer::start(cfg).expect("start server");
    (server, mgr)
}

fn connect(server: &NetworkServer) -> TcpStream {
    let stream = TcpStream::connect(server.local_addr()).expect("connect");
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    stream
        .set_write_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    stream.set_nodelay(true).unwrap();
    stream
}

/// 编码 RESP array-of-bulk-strings 命令.
fn cmd(args: &[&[u8]]) -> Vec<u8> {
    let mut out = format!("*{}\r\n", args.len()).into_bytes();
    for a in args {
        out.extend_from_slice(format!("${}\r\n", a.len()).as_bytes());
        out.extend_from_slice(a);
        out.extend_from_slice(b"\r\n");
    }
    out
}

/// 读取直到 buf 中包含 n 条完整 RESP 回复, 返回按顺序切分的回复.
fn read_replies(stream: &mut TcpStream, n: usize) -> Vec<Vec<u8>> {
    let mut buf: Vec<u8> = Vec::new();
    let mut tmp = [0u8; 4096];
    loop {
        let replies = split_replies(&buf);
        if replies.len() >= n {
            return replies.into_iter().take(n).collect();
        }
        let got = stream.read(&mut tmp).expect("read");
        assert!(got > 0, "connection closed while waiting for replies");
        buf.extend_from_slice(&tmp[..got]);
    }
}

/// 按 RESP 帧边界切分回复 (支持 + - : $ *).
fn split_replies(buf: &[u8]) -> Vec<Vec<u8>> {
    let mut out = Vec::new();
    let mut pos = 0;
    while pos < buf.len() {
        match reply_len(&buf[pos..]) {
            Some(n) => {
                out.push(buf[pos..pos + n].to_vec());
                pos += n;
            }
            None => break,
        }
    }
    out
}

/// 单条 RESP 回复的字节长度 (不完整返回 None).
fn reply_len(buf: &[u8]) -> Option<usize> {
    if buf.is_empty() {
        return None;
    }
    let line_end = find_crlf(buf)?;
    match buf[0] {
        b'+' | b'-' | b':' => Some(line_end + 2),
        b'$' => {
            let n: i64 = std::str::from_utf8(&buf[1..line_end]).ok()?.parse().ok()?;
            if n < 0 {
                Some(line_end + 2) // $-1
            } else {
                let total = line_end + 2 + n as usize + 2;
                (buf.len() >= total).then_some(total)
            }
        }
        b'*' => {
            let n: i64 = std::str::from_utf8(&buf[1..line_end]).ok()?.parse().ok()?;
            let mut pos = line_end + 2;
            for _ in 0..n.max(0) {
                let inner = reply_len(&buf[pos..])?;
                pos += inner;
            }
            Some(pos)
        }
        _ => None,
    }
}

fn find_crlf(buf: &[u8]) -> Option<usize> {
    buf.windows(2).position(|w| w == b"\r\n")
}

fn start_segment_server() -> (NetworkServer, Arc<ShardManager>, tempfile::TempDir) {
    let tmp = tempfile::tempdir().expect("tempdir");
    let opts = ShardManagerOptions {
        num_shards: 3,
        block_root: tmp.path().to_path_buf(),
        create_if_missing: true,
        io_backend: IoBackend::StdFs,
        io_config: IoBackendConfig::default(),
        chunk_cache_size: 4,
        reply_bus_count: None,
        wal_mode: Default::default(),
        page_size: 16384,
    };
    let mgr = Arc::new(ShardManager::open(opts).expect("open mgr"));
    mgr.create_db("app").expect("create db");
    mgr.create_table("app", "kv").expect("create table");
    let cfg = NetworkServerConfig {
        listen_addr: "127.0.0.1:0".parse().unwrap(),
        shard_manager: mgr.clone(),
        worker_count: 2,
        default_db: "app".to_string(),
        default_table: "kv".to_string(),
        inbox_capacity: 64,
        protocol: ProtocolKind::Resp,
        limits: KvLimits::default(),
        auth_password: None,
        worker_id_base: 0,
        sql_shared: network::new_sql_shared(),
        tls_config: None,
        shared_workers: None,
    };
    let server = NetworkServer::start(cfg).expect("start server");
    (server, mgr, tmp)
}

fn has_segment_store(root: &std::path::Path) -> bool {
    fn walk(dir: &std::path::Path) -> bool {
        let Ok(rd) = std::fs::read_dir(dir) else {
            return false;
        };
        for ent in rd.flatten() {
            let path = ent.path();
            if !path.is_dir() {
                continue;
            }
            if ent.file_name() == "segments"
                && let Ok(sub) = std::fs::read_dir(&path)
            {
                for s in sub.flatten() {
                    if s.file_name().to_string_lossy().starts_with("db_")
                        && s.path().join("handles").join("handle.base").exists()
                    {
                        return true;
                    }
                }
            }
            if walk(&path) {
                return true;
            }
        }
        false
    }
    walk(root)
}

#[path = "resp_e2e/resp_basic.rs"]
mod resp_basic;
#[path = "resp_e2e/resp_collections.rs"]
mod resp_collections;
#[path = "resp_e2e/resp_collections_extra.rs"]
mod resp_collections_extra;
#[path = "resp_e2e/resp_geo_bitmap.rs"]
mod resp_geo_bitmap;
#[path = "resp_e2e/resp_hash.rs"]
mod resp_hash;
#[path = "resp_e2e/resp_misc_string.rs"]
mod resp_misc_string;
#[path = "resp_e2e/resp_pipeline.rs"]
mod resp_pipeline;
#[path = "resp_e2e/resp_routing.rs"]
mod resp_routing;
#[path = "resp_e2e/resp_sql_adapter.rs"]
mod resp_sql_adapter;
#[path = "resp_e2e/resp_string_and_vector.rs"]
mod resp_string_and_vector;
