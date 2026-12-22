//! External-protocol e2e coverage for a 4 KiB database.
//!
//! Each test starts a real NetworkServer on an ephemeral loopback port and
//! speaks the public wire protocol directly over TCP.

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::sync::Arc;
use std::time::Duration;

use network::protocol::mysql as my;
use network::{KvLimits, NetworkServer, NetworkServerConfig, ProtocolKind};
use shard_manager::{ShardManager, ShardManagerOptions};
use storage::{IoBackend, IoBackendConfig};

struct TestServer {
    // Drop order is intentional: stop the server before its manager and tempdir.
    server: NetworkServer,
    mgr: Arc<ShardManager>,
    _tmp: tempfile::TempDir,
}

impl TestServer {
    fn start(protocol: ProtocolKind, default_page_size: u16, worker_id_base: u32) -> Self {
        let tmp = tempfile::tempdir().expect("tempdir");
        let opts = ShardManagerOptions {
            num_shards: 1,
            block_root: tmp.path().to_path_buf(),
            create_if_missing: true,
            io_backend: IoBackend::StdFs,
            io_config: IoBackendConfig::default(),
            chunk_cache_size: 4,
            reply_bus_count: None,
            wal_mode: Default::default(),
            page_size: default_page_size,
        };
        let mgr = Arc::new(ShardManager::open(opts).expect("open manager"));
        mgr.create_db_with_page_size("app", default_page_size)
            .expect("create default db");
        mgr.create_table("app", "kv").expect("create default table");

        let sql_shared = network::new_sql_shared();
        sql_shared.set_cluster_ctl(mgr.clone());
        let config = NetworkServerConfig {
            listen_addr: "127.0.0.1:0".parse().expect("ephemeral listen addr"),
            shard_manager: mgr.clone(),
            worker_count: 1,
            default_db: "app".to_string(),
            default_table: "kv".to_string(),
            inbox_capacity: 64,
            protocol,
            limits: KvLimits::default(),
            auth_password: None,
            worker_id_base,
            sql_shared,
            tls_config: None,
            shared_workers: None,
        };
        let server = NetworkServer::start(config).expect("start server");
        Self {
            server,
            mgr,
            _tmp: tmp,
        }
    }

    fn addr(&self) -> SocketAddr {
        self.server.local_addr()
    }

    fn shutdown(self) {
        self.server.shutdown().expect("shutdown server");
    }
}

fn connect(addr: SocketAddr) -> TcpStream {
    let stream = TcpStream::connect(addr).expect("connect");
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .expect("read timeout");
    stream
        .set_write_timeout(Some(Duration::from_secs(10)))
        .expect("write timeout");
    stream.set_nodelay(true).expect("nodelay");
    stream
}

fn assert_db_page_size(mgr: &ShardManager, db: &str, expected: u16) {
    assert!(
        mgr.db_view()
            .all_with_page_size()
            .iter()
            .any(|(name, page_size)| name.as_ref() == db && *page_size == expected),
        "{db} must remain {expected}-byte pages"
    );
}

fn has_segment_store(root: &std::path::Path) -> bool {
    fn walk(dir: &std::path::Path) -> bool {
        let Ok(entries) = std::fs::read_dir(dir) else {
            return false;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if !path.is_dir() {
                continue;
            }
            if entry.file_name() == "segments"
                && let Ok(shards) = std::fs::read_dir(&path)
            {
                for shard in shards.flatten() {
                    if shard.file_name().to_string_lossy().starts_with("db_")
                        && shard.path().join("handles").join("handle.base").exists()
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

#[path = "dynamic_page_size_protocol_tests/http.rs"]
mod http;
#[path = "dynamic_page_size_protocol_tests/mysql.rs"]
mod mysql;
#[path = "dynamic_page_size_protocol_tests/resp.rs"]
mod resp;
