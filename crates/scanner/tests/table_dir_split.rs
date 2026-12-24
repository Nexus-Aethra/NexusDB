//! Regression: a db whose TableDirectory btree split (its root became an
//! internal page) must still be listed completely by the offline scanner.
//!
//! Before the engine persisted the post-split directory root in the MetaPage,
//! the scanner could only see the left-half leaf; `dbs` and catalog
//! auto-resolution silently missed every table in the right half.

use std::path::Path;
use std::process::Command;

use shard_manager::{ShardManager, ShardManagerOptions};
use storage::{IoBackend, IoBackendConfig};

const TABLES: usize = 300;

fn run_scan(dir: &Path, args: &[&str]) -> (String, String, i32) {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_nexusdb-scanner"));
    cmd.arg("--dir").arg(dir);
    cmd.arg("--block-file-id-override").arg("1");
    cmd.args(args);
    let out = cmd.output().expect("run scanner");
    (
        String::from_utf8_lossy(&out.stdout).into_owned(),
        String::from_utf8_lossy(&out.stderr).into_owned(),
        out.status.code().unwrap_or(-1),
    )
}

fn json_lines(stdout: &str) -> Vec<serde_json::Value> {
    stdout
        .lines()
        .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
        .collect()
}

#[test]
fn dbs_lists_every_table_after_directory_root_split() {
    let tmp = tempfile::tempdir().unwrap();
    let opts = ShardManagerOptions {
        num_shards: 1,
        block_root: tmp.path().to_path_buf(),
        create_if_missing: true,
        io_backend: IoBackend::StdFs,
        io_config: IoBackendConfig::default(),
        chunk_cache_size: 8,
        reply_bus_count: None,
        wal_mode: Default::default(),
        page_size: 4096,
    };
    let mgr = ShardManager::open(opts).expect("open manager");
    mgr.create_db("big").expect("create db");
    let mut names = Vec::with_capacity(TABLES);
    for i in 0..TABLES {
        let name = format!("t{i:04}");
        mgr.create_table("big", &name).expect("create table");
        names.push(name);
    }
    mgr.close().expect("close manager");

    let (stdout, stderr, code) = run_scan(tmp.path(), &["--json", "dbs"]);
    assert_eq!(code, 0, "dbs failed: {stderr} stdout={stdout}");
    let rows = json_lines(&stdout);
    assert!(
        rows.iter().all(|r| r["bad"] != true),
        "catalog must stay healthy: {stdout}"
    );
    let listed: Vec<&str> = rows
        .iter()
        .filter(|r| r["db_name"] == "big")
        .filter_map(|r| r["table_name"].as_str())
        .collect();
    assert_eq!(
        listed.len(),
        TABLES,
        "dbs must list every table after the directory split: {stdout}"
    );
    assert!(listed.contains(&names[TABLES - 1].as_str()));

    // The right-half table root must still auto-resolve to its owning table.
    let last_root = rows
        .iter()
        .find(|r| r["table_name"] == names[TABLES - 1].as_str())
        .and_then(|r| r["root_vpid"].as_u64())
        .expect("last table root row");
    let (stdout, stderr, code) = run_scan(
        tmp.path(),
        &[
            "--json",
            "merge",
            &last_root.to_string(),
            "-f",
            "json",
            "--include-wal",
        ],
    );
    assert_eq!(
        code, 0,
        "merge must resolve a right-half table root: {stderr} stdout={stdout}"
    );
}
