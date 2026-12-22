//! 复现 stress.rs 的 verify error bug.
//!
//! 关键发现: phase 1 (warmup 200 puts per client × 6 clients) + phase 2 (mixed)
//! 才会触发 missing key. 单独 phase 2 不行.

use shard_manager::{ShardManager, ShardManagerOptions};
use storage::{IoBackend, IoBackendConfig};

const NUM_SHARDS: usize = 6;
const NUM_CLIENTS: usize = 6;
const PHASE2_OPS_PER_CLIENT: usize = 10_000;
const VALUE_LEN: usize = 32;

fn make_mgr() -> (
    tempfile::TempDir,
    std::sync::Arc<shard_manager::ShardManager>,
) {
    let tmp = tempfile::tempdir().unwrap();
    let opts = ShardManagerOptions {
        num_shards: NUM_SHARDS,
        block_root: tmp.path().to_path_buf(),
        create_if_missing: true,
        io_backend: IoBackend::StdFs,
        io_config: IoBackendConfig::default(),
        chunk_cache_size: 16,
        reply_bus_count: None,
        wal_mode: Default::default(),
        page_size: 16384,
    };
    let mgr = ShardManager::open(opts).expect("open");
    mgr.create_db("bench").unwrap();
    mgr.create_table("bench", "kv").unwrap();
    (tmp, std::sync::Arc::new(mgr))
}

#[path = "repro_verify/concurrent_puts.rs"]
mod concurrent_puts;
#[path = "repro_verify/minimal.rs"]
mod minimal;
#[path = "repro_verify/phases.rs"]
mod phases;
#[path = "repro_verify/warmup.rs"]
mod warmup;
