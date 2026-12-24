//! End-to-end tests for the scanner SegmentV2 toolchain commands against
//! real segment_v2 engine data directories.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::Command;

use shard_manager::{ShardManager, ShardManagerOptions};
use storage::{IoBackend, IoBackendConfig};

struct Fixture {
    _tmp: tempfile::TempDir,
    root: PathBuf,
    keys: Vec<(String, Vec<u8>)>,
}

fn setup_segment_v2(num_shards: usize) -> Fixture {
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
    // Large value is stored through a segment extent manifest.
    let big_key = "bigblob".to_string();
    let big_val = vec![0xA5u8; 70 * 1024];
    mgr.put("app", "kv", big_key.as_bytes(), &big_val, 0)
        .expect("put big");
    keys.push((big_key, big_val));
    // Multi-page value exercises segment extent resolution.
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
    let fx = setup_segment_v2(2);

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

/// Encode one legacy v2 frame for `db`.`table` (enough for scanner WAL tests).
fn v2_frame(db: &str, table: &str, op: u8, key: &[u8], value: Option<&[u8]>, seq: u64) -> Vec<u8> {
    let mut payload = vec![op];
    payload.extend_from_slice(&(db.len() as u16).to_le_bytes());
    payload.extend_from_slice(db.as_bytes());
    payload.extend_from_slice(&(table.len() as u16).to_le_bytes());
    payload.extend_from_slice(table.as_bytes());
    payload.extend_from_slice(&(key.len() as u32).to_le_bytes());
    payload.extend_from_slice(key);
    payload.extend_from_slice(&1u64.to_le_bytes());
    payload.extend_from_slice(&0u64.to_le_bytes());
    payload.extend_from_slice(&seq.to_le_bytes());
    let value = value.unwrap_or(&[]);
    payload.extend_from_slice(&(value.len() as u32).to_le_bytes());
    payload.extend_from_slice(value);
    let mut frame = Vec::new();
    frame.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    frame.extend_from_slice(&storage::wal::crc32(&payload).to_le_bytes());
    frame.extend_from_slice(&payload);
    frame
}

/// Encode one legacy v2 SegmentPut frame for app.kv.
fn v2_put_frame(key: &[u8], value: &[u8], seq: u64) -> Vec<u8> {
    v2_frame("app", "kv", 3, key, Some(value), seq)
}

/// One valid record followed by a frame with a bad CRC (reported as Corrupt).
fn corrupt_tail_segment() -> Vec<u8> {
    let mut buf = v2_put_frame(b"wal-key", b"wal-val", 1);
    buf.extend_from_slice(&0u32.to_le_bytes());
    buf.extend_from_slice(&0xDEAD_BEEFu32.to_le_bytes());
    buf
}

/// Minimal valid v3 segment header (no records, no footer).
fn v3_header(shard_id: u32, seq: u64) -> Vec<u8> {
    let mut header = vec![0u8; 32];
    header[0..8].copy_from_slice(b"NXWAL\0\0\0");
    header[8..10].copy_from_slice(&3u16.to_le_bytes());
    header[12..16].copy_from_slice(&shard_id.to_le_bytes());
    header[16..24].copy_from_slice(&seq.to_le_bytes());
    let crc = storage::wal::crc32(&header[0..24]);
    header[24..28].copy_from_slice(&crc.to_le_bytes());
    header
}

#[test]
fn merge_include_wal_reports_corrupt_segment_in_json() {
    let fx = setup_segment_v2(2);
    std::fs::write(fx.root.join("shard_0.wal.042424"), corrupt_tail_segment()).unwrap();
    let (stdout, _stderr, code) = run_scan(
        &fx.root,
        true,
        &["--json", "merge", "2", "-f", "json", "--include-wal"],
    );
    assert_eq!(code, 1, "merge with damaged WAL must exit 1: {stdout}");
    let rows = json_lines(&stdout);
    assert!(
        rows.iter()
            .any(|r| r["type"] == "wal_corrupt" || r["type"] == "wal_torn_tail"),
        "JSON damage row expected: {stdout}"
    );
    let summary = rows
        .iter()
        .find(|r| r["type"] == "summary")
        .unwrap_or_else(|| panic!("summary row missing: {stdout}"));
    assert!(
        summary["wal_bad"].as_u64().unwrap_or(0) > 0,
        "summary must count bad WAL segments: {stdout}"
    );
}

#[test]
fn wal_dump_limit_still_reports_tail_damage() {
    let tmp = tempfile::tempdir().unwrap();
    std::fs::write(
        tmp.path().join("shard_0.wal.000001"),
        corrupt_tail_segment(),
    )
    .unwrap();
    let (stdout, _stderr, code) = run_scan(
        tmp.path(),
        false,
        &["--json", "wal-dump", "--seq", "1", "--limit", "1"],
    );
    assert_eq!(code, 0, "wal-dump is diagnostic and exits 0: {stdout}");
    let rows = json_lines(&stdout);
    let records: Vec<_> = rows.iter().filter(|r| r["op"].is_string()).collect();
    assert_eq!(
        records.len(),
        1,
        "limit should cap emitted records: {stdout}"
    );
    assert!(
        records.iter().all(|r| r.get("crc_ok").is_none()),
        "crc_ok field should be removed: {stdout}"
    );
    assert!(
        rows.iter().any(|r| r["corrupt"] == true),
        "tail corruption after limit must still be reported: {stdout}"
    );
    assert!(
        rows.iter().any(|r| r["type"] == "wal_limit"),
        "wal_limit truncation notice expected: {stdout}"
    );
    let summary = rows
        .iter()
        .find(|r| r["type"] == "summary")
        .unwrap_or_else(|| panic!("summary expected: {stdout}"));
    assert_eq!(summary["frames"], 1);
    assert_eq!(summary["bad"], 1);
}

#[test]
fn wal_dump_reports_header_filename_mismatch() {
    let tmp = tempfile::tempdir().unwrap();
    std::fs::write(tmp.path().join("shard_0.wal.000001"), v3_header(7, 9)).unwrap();
    let (stdout, _stderr, code) = run_scan(tmp.path(), false, &["wal-dump", "--seq", "1"]);
    assert_eq!(code, 0);
    assert!(
        stdout.contains("[WAL-CORRUPT]"),
        "human header mismatch report expected: {stdout}"
    );
    let (stdout, _stderr, code) =
        run_scan(tmp.path(), false, &["--json", "wal-dump", "--seq", "1"]);
    assert_eq!(code, 0);
    let rows = json_lines(&stdout);
    let mismatch = rows
        .iter()
        .find(|r| r["type"] == "wal_header_mismatch")
        .unwrap_or_else(|| panic!("wal_header_mismatch expected: {stdout}"));
    assert_eq!(mismatch["header_shard_id"], 7);
    assert_eq!(mismatch["header_segment_seq"], 9);
    let summary = rows
        .iter()
        .find(|r| r["type"] == "summary")
        .unwrap_or_else(|| panic!("summary expected: {stdout}"));
    assert_eq!(summary["bad"], 1);
}

/// `merge --include-wal` must only replay the exported table's records.
///
/// A shard WAL is shared by every table in that shard and pkey bytes carry no
/// table prefix. Replaying other tables' records used to insert foreign keys,
/// overwrite same-key rows, and let other tables' deletes remove rows.
#[test]
fn merge_include_wal_ignores_other_tables() {
    let fx = setup_segment_v2(2);
    let encoded = |k: &str| hex::decode(phys_key(k)).unwrap();
    let mut segment = Vec::new();
    // app.kv update: must apply.
    segment.extend_from_slice(&v2_frame(
        "app",
        "kv",
        3,
        &encoded("key000"),
        Some(b"kv-updated"),
        1,
    ));
    // app.other update on an existing kv key: must not overwrite.
    segment.extend_from_slice(&v2_frame(
        "app",
        "other",
        3,
        &encoded("key001"),
        Some(b"other-value"),
        2,
    ));
    // app.other delete of an existing kv key: must not remove it.
    segment.extend_from_slice(&v2_frame("app", "other", 4, &encoded("key002"), None, 3));
    // app.other new key: must not leak into the export.
    segment.extend_from_slice(&v2_frame(
        "app",
        "other",
        3,
        &encoded("ghost"),
        Some(b"ghost"),
        4,
    ));
    std::fs::write(fx.root.join("shard_0.wal.000001"), &segment).unwrap();

    // Baseline export (page-pool walk only): leaf values are raw page bytes
    // (the 8-byte data_id for segment_v2 tables), so compare against it rather
    // than against the logical values written through the manager.
    let (base_stdout, _stderr, base_code) =
        run_scan(&fx.root, true, &["--json", "merge", "2", "-f", "json"]);
    assert_eq!(base_code, 0, "baseline merge should succeed: {base_stdout}");
    let mut base = BTreeMap::new();
    for row in &json_lines(&base_stdout) {
        if let (Some(k), Some(v)) = (row["key"].as_str(), row["value"].as_str()) {
            base.insert(k.to_string(), v.to_string());
        }
    }

    let (stdout, _stderr, code) = run_scan(
        &fx.root,
        true,
        &["--json", "merge", "2", "-f", "json", "--include-wal"],
    );
    assert_eq!(code, 0, "merge should succeed: {stdout}");
    let rows = json_lines(&stdout);
    let mut map = BTreeMap::new();
    for row in &rows {
        if let (Some(k), Some(v)) = (row["key"].as_str(), row["value"].as_str()) {
            map.insert(k.to_string(), v.to_string());
        }
    }
    assert_eq!(
        map.get(&phys_key("key000")).map(String::as_str),
        Some(hex::encode(b"kv-updated").as_str()),
        "own table WAL put must apply"
    );
    assert_eq!(
        map.get(&phys_key("key001")),
        base.get(&phys_key("key001")),
        "other table put must not overwrite"
    );
    assert_eq!(
        map.get(&phys_key("key002")),
        base.get(&phys_key("key002")),
        "other table delete must not remove the row"
    );
    assert!(
        !map.contains_key(&phys_key("ghost")),
        "other table key must not leak into the export"
    );
    let summary = rows
        .iter()
        .find(|r| r["type"] == "summary")
        .unwrap_or_else(|| panic!("summary expected: {stdout}"));
    assert_eq!(summary["wal_puts"], 1);
    assert_eq!(summary["wal_dels"], 0);
    assert_eq!(summary["wal_skipped_other_table"], 3);
}

/// An explicit scope that does not own the exported root must fail: replaying
/// it would mix another table's records, which is the bug this scoping fixes.
#[test]
fn merge_include_wal_rejects_mismatched_scope() {
    let fx = setup_segment_v2(2);
    let (_stdout, stderr, code) = run_scan(
        &fx.root,
        true,
        &[
            "--json",
            "merge",
            "2",
            "-f",
            "json",
            "--include-wal",
            "--db",
            "app",
            "--table",
            "other",
        ],
    );
    assert_eq!(
        code, 2,
        "mismatched --db/--table must fail instead of replaying another table"
    );
    assert!(
        stderr.contains("does not map root vpid"),
        "unexpected stderr: {stderr}"
    );
}

/// An explicit scope that matches the catalog must still be accepted: the
/// mismatched-scope validation must not block a legitimate rescue run.
#[test]
fn merge_include_wal_accepts_matching_scope() {
    let fx = setup_segment_v2(2);
    let encoded = hex::decode(phys_key("key000")).unwrap();
    let segment = v2_frame("app", "kv", 3, &encoded, Some(b"scoped-update"), 1);
    std::fs::write(fx.root.join("shard_0.wal.000001"), &segment).unwrap();

    let (stdout, stderr, code) = run_scan(
        &fx.root,
        true,
        &[
            "--json",
            "merge",
            "2",
            "-f",
            "json",
            "--include-wal",
            "--db",
            "app",
            "--table",
            "kv",
        ],
    );
    assert_eq!(code, 0, "matching scope must be accepted: {stderr}");
    let rows = json_lines(&stdout);
    let summary = rows
        .iter()
        .find(|r| r["type"] == "summary")
        .unwrap_or_else(|| panic!("summary expected: {stdout}"));
    assert_eq!(summary["wal_puts"], 1, "scoped WAL put must apply");
    assert_eq!(summary["wal_skipped_other_table"], 0);
}

#[test]
fn merge_include_wal_requires_paired_scope_flags() {
    let fx = setup_segment_v2(2);
    let (_stdout, stderr, code) = run_scan(
        &fx.root,
        true,
        &[
            "--json",
            "merge",
            "2",
            "-f",
            "json",
            "--include-wal",
            "--db",
            "app",
        ],
    );
    assert_eq!(code, 2, "a lone --db must fail");
    assert!(
        stderr.contains("pass both --db and --table"),
        "unexpected stderr: {stderr}"
    );
}

#[test]
fn merge_scope_flags_require_include_wal() {
    let fx = setup_segment_v2(2);
    let (_stdout, stderr, code) = run_scan(
        &fx.root,
        true,
        &[
            "--json", "merge", "2", "-f", "json", "--db", "app", "--table", "kv",
        ],
    );
    assert_eq!(code, 2, "--db/--table without --include-wal must fail");
    assert!(
        stderr.contains("require --include-wal"),
        "unexpected stderr: {stderr}"
    );
}
