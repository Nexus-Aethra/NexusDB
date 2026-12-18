//! End-to-end tests for the scanner SegmentV2 toolchain commands against
//! real engine data directories (segment_v2 and legacy fixtures).

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::Command;

use shard_manager::{ShardManager, ShardManagerOptions};
use storage::{IoBackend, IoBackendConfig, TableFormat};

struct Fixture {
    _tmp: tempfile::TempDir,
    root: PathBuf,
    keys: Vec<(String, Vec<u8>)>,
}

fn setup_with_format(format: TableFormat, num_shards: usize) -> Fixture {
    let tmp = tempfile::tempdir().unwrap();
    let opts = ShardManagerOptions {
        num_shards,
        block_root: tmp.path().to_path_buf(),
        create_if_missing: true,
        io_backend: IoBackend::StdFs,
        io_config: IoBackendConfig::default(),
        chunk_cache_size: 4,
        reply_bus_count: None,
        wal_mode: Default::default(),
        table_format: format,
        page_size: 16384,
    };
    let mgr = ShardManager::open(opts).expect("open mgr");
    mgr.create_db("app").expect("create db");
    mgr.create_table("app", "kv").expect("create table");
    let mut keys = Vec::new();
    for i in 0..16u32 {
        let key = format!("key{i:03}");
        let val = format!("value-{i:03}").into_bytes();
        mgr.put("app", "kv", key.as_bytes(), &val, 0).expect("put");
        keys.push((key, val));
    }
    // Large value: legacy -> overflow chain; segment_v2 -> extent manifest.
    let big_key = "bigblob".to_string();
    let big_val = vec![0xA5u8; 70 * 1024];
    mgr.put("app", "kv", big_key.as_bytes(), &big_val, 0)
        .expect("put big");
    keys.push((big_key, big_val));
    // Overflow-threshold value for legacy (> 4000 bytes).
    let ov_key = "overflow".to_string();
    let ov_val = vec![0x5Au8; 5000];
    mgr.put("app", "kv", ov_key.as_bytes(), &ov_val, 0)
        .expect("put overflow");
    keys.push((ov_key, ov_val));
    mgr.close().expect("close");
    Fixture {
        root: tmp.path().to_path_buf(),
        _tmp: tmp,
        keys,
    }
}

fn run_scan(dir: &Path, mate_bridge: bool, args: &[&str]) -> (String, String, i32) {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_nexusdb-scanner"));
    cmd.arg("--dir").arg(dir);
    if mate_bridge {
        cmd.arg("--block-file-id-override").arg("1");
    }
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
        .filter_map(|l| serde_json::from_str::<serde_json::Value>(l).ok())
        .collect()
}

fn phys_key(key: &str) -> String {
    format!("53{:02x}{}", key.len(), hex::encode(key))
}

fn export_table_map(stdout: &str) -> BTreeMap<String, String> {
    let mut map = BTreeMap::new();
    for row in json_lines(stdout) {
        if let (Some(k), Some(v)) = (row["key"].as_str(), row["value"].as_str()) {
            map.insert(k.to_string(), v.to_string());
        }
    }
    map
}

#[test]
fn segment_toolchain_inspects_segment_v2_store() {
    let fx = setup_with_format(TableFormat::SegmentV2, 2);

    // dbs: new 16B table entry reports format + page_size.
    let (stdout, _stderr, code) = run_scan(&fx.root, true, &["--json", "dbs"]);
    assert_eq!(code, 0, "dbs should succeed");
    let rows = json_lines(&stdout);
    assert!(!rows.is_empty(), "dbs must list tables");
    for row in &rows {
        assert_eq!(row["table_name"], "kv");
        assert_eq!(row["format"], "segment_v2");
        assert_eq!(row["page_size"], 16384);
    }

    // segments: committed headers should be valid.
    let (stdout, _stderr, code) = run_scan(&fx.root, false, &["--json", "segments"]);
    assert_eq!(code, 0, "segments should succeed");
    let rows = json_lines(&stdout);
    assert!(!rows.is_empty(), "segments must find segment files");
    assert!(rows.iter().all(|r| r["state"] == "ok"), "all headers ok");
    assert!(rows.iter().any(|r| r["records"].as_u64().unwrap_or(0) > 0));

    // segment-dump: value and extent records visible.
    let (stdout, _stderr, code) = run_scan(&fx.root, false, &["--json", "segment-dump"]);
    assert_eq!(code, 0, "segment-dump should succeed");
    let rows = json_lines(&stdout);
    assert!(
        rows.iter().any(|r| r["kind"] == "value"),
        "value records expected"
    );
    assert!(
        rows.iter().any(|r| r["kind"] == "extent_manifest"),
        "extent manifest expected for 70KiB value"
    );
    assert!(rows.iter().all(|r| r["crc_ok"] == true));

    // handle-dump: alive handles for all keys.
    let (stdout, _stderr, code) = run_scan(&fx.root, false, &["--json", "handle-dump"]);
    assert_eq!(code, 0, "handle-dump should succeed");
    let rows = json_lines(&stdout);
    assert!(rows.len() >= fx.keys.len());
    assert!(rows.iter().any(|r| r["flags"] == "alive"));

    // segment-verify: zero errors.
    let (stdout, _stderr, code) = run_scan(&fx.root, false, &["--json", "segment-verify"]);
    assert_eq!(code, 0, "segment-verify should succeed");
    let rows = json_lines(&stdout);
    assert!(!rows.is_empty());
    let summary = rows
        .iter()
        .find(|r| r["event"] == "segment_verify_summary")
        .expect("verify summary row");
    assert_eq!(summary["errors"], 0, "verify must find no errors: {stdout}");
    assert_eq!(summary["header_ok"], true);

    // export-table: every key resolved through index -> data_id -> handle -> value.
    let (stdout, _stderr, code) = run_scan(
        &fx.root,
        true,
        &[
            "--json",
            "export-table",
            "--table",
            "kv",
            "--db",
            "app",
            "--format",
            "json",
        ],
    );
    assert_eq!(code, 0, "export-table should succeed: stdout={stdout}");
    let map = export_table_map(&stdout);
    assert_eq!(map.len(), fx.keys.len());
    for (k, v) in &fx.keys {
        let pk = phys_key(k);
        let got = map.get(&pk).unwrap_or_else(|| panic!("missing key {k}"));
        assert_eq!(got, &hex::encode(v), "value mismatch for {k}");
    }
}

#[test]
fn migrate_legacy_table_to_segment_v2_copy() {
    let fx = setup_with_format(TableFormat::Legacy, 2);

    // Baseline export (legacy path expands overflow values).
    let (baseline_stdout, _e, code) = run_scan(
        &fx.root,
        true,
        &[
            "--json",
            "export-table",
            "--table",
            "kv",
            "--db",
            "app",
            "--format",
            "json",
        ],
    );
    assert_eq!(
        code, 0,
        "legacy export-table should succeed: stdout={baseline_stdout}"
    );
    let baseline = export_table_map(&baseline_stdout);
    assert_eq!(baseline.len(), fx.keys.len());

    let tmp = tempfile::tempdir().unwrap();
    let out_dir = tmp.path().join("migrated");
    let out_str = out_dir.to_string_lossy().to_string();
    let (stdout, stderr, code) = run_scan(
        &fx.root,
        true,
        &[
            "--json",
            "migrate",
            "--db",
            "app",
            "--table",
            "kv",
            "--out-dir",
            &out_str,
        ],
    );
    assert_eq!(
        code, 0,
        "migrate should succeed: stdout={stdout} stderr={stderr}"
    );
    let rows = json_lines(&stdout);
    assert!(rows.iter().any(|r| r["state"] == "migrated"));

    // Migrate refuses to overwrite an existing output directory.
    let (_stdout, stderr2, code2) = run_scan(
        &fx.root,
        true,
        &[
            "--json",
            "migrate",
            "--db",
            "app",
            "--table",
            "kv",
            "--out-dir",
            &out_str,
        ],
    );
    assert_ne!(code2, 0, "migrate must refuse existing out-dir");
    assert!(stderr2.contains("already exists"), "stderr={stderr2}");

    // dbs on migrated copy: segment_v2 + 16KiB.
    let (stdout, _stderr, code) = run_scan(&out_dir, true, &["--json", "dbs"]);
    assert_eq!(code, 0);
    let dbs = json_lines(&stdout);
    assert!(!dbs.is_empty());
    assert!(dbs
        .iter()
        .all(|r| r["format"] == "segment_v2" && r["page_size"] == 16384));

    // verify clean.
    let (stdout, _stderr, code) = run_scan(&out_dir, false, &["--json", "segment-verify"]);
    assert_eq!(code, 0);
    let rows = json_lines(&stdout);
    let summary = rows
        .iter()
        .find(|r| r["event"] == "segment_verify_summary")
        .expect("verify summary row");
    assert_eq!(summary["errors"], 0, "verify errors: {stdout}");

    // export-table on migrated copy matches baseline.
    let (stdout, _stderr, code) = run_scan(
        &out_dir,
        true,
        &[
            "--json",
            "export-table",
            "--table",
            "kv",
            "--db",
            "app",
            "--format",
            "json",
        ],
    );
    assert_eq!(code, 0);
    let migrated = export_table_map(&stdout);
    assert_eq!(migrated, baseline, "exported rows must match pre-migration");

    // The real engine can open the migrated copy and read every value via the
    // segment_v2 path (index -> data_id -> handle -> segment/extent).
    let opts = ShardManagerOptions {
        num_shards: 2,
        block_root: out_dir.clone(),
        create_if_missing: false,
        io_backend: IoBackend::StdFs,
        io_config: IoBackendConfig::default(),
        chunk_cache_size: 4,
        reply_bus_count: None,
        wal_mode: Default::default(),
        table_format: TableFormat::Legacy,
        page_size: 16384,
    };
    let mgr = ShardManager::open(opts).expect("open migrated dir");
    for (k, v) in &fx.keys {
        let got = mgr
            .get("app", "kv", k.as_bytes(), 0)
            .unwrap_or_else(|e| panic!("get {k}: {e:?}"));
        assert_eq!(
            got.as_deref(),
            Some(v.as_slice()),
            "engine read mismatch for {k}"
        );
    }
    mgr.close().expect("close migrated");
}
