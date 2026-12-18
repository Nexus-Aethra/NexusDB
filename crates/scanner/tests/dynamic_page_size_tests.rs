//! Scanner regression: per-db runtime page sizes in one shard.

use std::collections::BTreeMap;
use std::path::Path;
use std::process::Command;

use shard_manager::{ShardManager, ShardManagerOptions};
use storage::{IoBackend, IoBackendConfig};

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

fn phys_key(key: &str) -> String {
    format!("53{:02x}{}", key.len(), hex::encode(key))
}

#[test]
fn scanner_reads_mixed_db_page_sizes() {
    let tmp = tempfile::tempdir().unwrap();
    let opts = ShardManagerOptions {
        num_shards: 1,
        block_root: tmp.path().to_path_buf(),
        create_if_missing: true,
        io_backend: IoBackend::StdFs,
        io_config: IoBackendConfig::default(),
        chunk_cache_size: 4,
        reply_bus_count: None,
        wal_mode: Default::default(),
        table_format: storage::TableFormat::Legacy,
        page_size: 16384,
    };
    let mgr = ShardManager::open(opts).expect("open manager");
    let mut expected = BTreeMap::new();
    for (db, page_size) in [("small", 4096u16), ("large", 32768u16)] {
        mgr.create_db_with_page_size(db, page_size)
            .expect("create db");
        mgr.create_table(db, "kv").expect("create table");
        for i in 0..80u32 {
            let key = format!("{db}-key-{i:03}");
            let value = format!("{db}-value-{i:03}");
            mgr.put(db, "kv", key.as_bytes(), value.as_bytes(), 0)
                .expect("put");
            expected.insert((db.to_string(), phys_key(&key)), hex::encode(value));
        }
    }
    mgr.close().expect("close manager");

    let (stdout, stderr, code) = run_scan(tmp.path(), &["--json", "dbs"]);
    assert_eq!(code, 0, "dbs failed: {stderr} stdout={stdout}");
    let rows = json_lines(&stdout);
    assert_eq!(rows.len(), 2, "dbs rows: {rows:?}");
    for row in rows {
        let db = row["db_name"].as_str().unwrap();
        let expected_size = if db == "small" { 4096 } else { 32768 };
        assert_eq!(row["db_page_size"], expected_size);
        assert_eq!(row["page_size"], expected_size);
    }

    for db in ["small", "large"] {
        let (stdout, stderr, code) = run_scan(
            tmp.path(),
            &[
                "--json",
                "export-table",
                "--table",
                "kv",
                "--db",
                db,
                "--format",
                "json",
            ],
        );
        assert_eq!(code, 0, "export {db} failed: {stderr} stdout={stdout}");
        let mut got = BTreeMap::new();
        for row in json_lines(&stdout) {
            if let (Some(key), Some(value)) = (row["key"].as_str(), row["value"].as_str()) {
                got.insert((db.to_string(), key.to_string()), value.to_string());
            }
        }
        let want: BTreeMap<_, _> = expected
            .iter()
            .filter(|((db_name, _), _)| db_name == db)
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect();
        assert_eq!(got, want, "export mismatch for {db}");
    }
}
