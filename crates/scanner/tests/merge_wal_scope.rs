//! End-to-end tests for `merge --include-wal` scope resolution when the
//! catalog is damaged or incomplete.

use std::path::{Path, PathBuf};
use std::process::Command;

use shard_manager::{ShardManager, ShardManagerOptions};
use storage::{IoBackend, IoBackendConfig};

const PAGE: usize = 16 * 1024;

struct Fixture {
    _tmp: tempfile::TempDir,
    root: PathBuf,
}

fn setup_fixture() -> Fixture {
    let tmp = tempfile::tempdir().unwrap();
    let opts = ShardManagerOptions {
        num_shards: 2,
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
    mgr.put("app", "kv", b"key000", b"value-000", 0)
        .expect("put");
    mgr.put("app", "kv", b"key001", b"value-001", 0)
        .expect("put");
    mgr.close().expect("close");
    Fixture {
        root: tmp.path().to_path_buf(),
        _tmp: tmp,
    }
}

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

fn shard_dir(root: &Path, shard: u32) -> PathBuf {
    root.join(format!("shard_{shard}"))
        .join("default")
        .join(format!("shard_{shard}"))
}

/// Resolve a vpid through `page.mate`, applying the same `file_id + 1`
/// bridge the scanner is given via `--block-file-id-override 1`.
fn page_location(root: &Path, shard: u32, vpid: u64) -> (PathBuf, u64) {
    let dir = shard_dir(root, shard);
    let mate = std::fs::read(dir.join("page.mate")).expect("read page.mate");
    let i = vpid as usize * 8;
    let mut slot = [0u8; 8];
    slot.copy_from_slice(&mate[i..i + 8]);
    let pid = page::PidLocation::from_bytes(&slot);
    let path = dir.join(format!("{:06}.block", pid.file_id() + 1));
    let offset = pid.chunk_idx() as u64 * 1024 * 1024 + pid.page_idx() as u64 * PAGE as u64;
    (path, offset)
}

fn read_page(root: &Path, shard: u32, vpid: u64) -> Vec<u8> {
    let (path, offset) = page_location(root, shard, vpid);
    let bytes = std::fs::read(path).expect("read block");
    bytes[offset as usize..offset as usize + PAGE].to_vec()
}

fn write_page(root: &Path, shard: u32, vpid: u64, page: &[u8]) {
    use std::io::{Seek, SeekFrom, Write};
    assert_eq!(page.len(), PAGE);
    let (path, offset) = page_location(root, shard, vpid);
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .open(path)
        .expect("open block");
    file.seek(SeekFrom::Start(offset)).expect("seek");
    file.write_all(page).expect("write page");
}

fn json_rows(stdout: &str) -> Vec<serde_json::Value> {
    stdout
        .lines()
        .filter_map(|l| serde_json::from_str::<serde_json::Value>(l).ok())
        .collect()
}

fn summary_row(stdout: &str) -> serde_json::Value {
    json_rows(stdout)
        .into_iter()
        .find(|v| v["type"] == "summary")
        .unwrap_or_else(|| panic!("summary row missing: {stdout}"))
}

fn v2_put_frame(key: &[u8], value: &[u8], seq: u64) -> Vec<u8> {
    let db = "app";
    let table = "kv";
    let mut payload = vec![3u8]; // SegmentPut
    payload.extend_from_slice(&(db.len() as u16).to_le_bytes());
    payload.extend_from_slice(db.as_bytes());
    payload.extend_from_slice(&(table.len() as u16).to_le_bytes());
    payload.extend_from_slice(table.as_bytes());
    payload.extend_from_slice(&(key.len() as u32).to_le_bytes());
    payload.extend_from_slice(key);
    payload.extend_from_slice(&1u64.to_le_bytes());
    payload.extend_from_slice(&0u64.to_le_bytes());
    payload.extend_from_slice(&seq.to_le_bytes());
    payload.extend_from_slice(&(value.len() as u32).to_le_bytes());
    payload.extend_from_slice(value);
    let mut frame = Vec::new();
    frame.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    frame.extend_from_slice(&storage::wal::crc32(&payload).to_le_bytes());
    frame.extend_from_slice(&payload);
    frame
}

/// Both MetaPages unreadable: explicit scope is the rescue path and must be
/// accepted, while auto-resolution has nothing to resolve from.
#[test]
fn merge_accepts_explicit_scope_when_meta_pages_are_damaged() {
    let fx = setup_fixture();
    for shard in 0..2 {
        write_page(&fx.root, shard, 0, &vec![0u8; PAGE]);
    }

    let (stdout, stderr, code) = run_scan(
        &fx.root,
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
        code, 0,
        "explicit scope must be accepted when the catalog is unreadable: {stderr}"
    );
    assert!(
        !stderr.contains("does not map root vpid"),
        "damaged catalog must not reject the explicit scope: {stderr}"
    );
    assert!(summary_row(&stdout).is_object());

    let (_stdout, stderr, code) = run_scan(
        &fx.root,
        &["--json", "merge", "2", "-f", "json", "--include-wal"],
    );
    assert_eq!(
        code, 2,
        "auto-resolution must fail without a readable catalog"
    );
    assert!(
        stderr.contains("cannot resolve which table owns root vpid"),
        "unexpected stderr: {stderr}"
    );
}

/// One damaged shard must not be masked by a clean shard: the catalog as a
/// whole is not authoritative, so an explicit scope is not rejected.
#[test]
fn merge_does_not_trust_catalog_when_one_shard_is_damaged() {
    let fx = setup_fixture();
    write_page(&fx.root, 0, 0, &vec![0u8; PAGE]);

    let (stdout, stderr, code) = run_scan(
        &fx.root,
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
        code, 0,
        "one damaged shard must disable catalog trust: {stderr}"
    );
    assert!(
        stderr.contains("damaged catalog maps root vpid 2 to app.kv"),
        "conflicting damaged-catalog mapping warning expected: {stderr}"
    );
    assert!(summary_row(&stdout).is_object());
}

/// A damaged table-directory leaf header (free_off out of range on shard 0,
/// stale vpid on shard 1) still yields decodable entries: rescue must recover
/// them and auto-resolution must keep working.
#[test]
fn merge_recovers_entries_from_damaged_table_dir_leaves() {
    let fx = setup_fixture();
    let encoded =
        hex::decode(format!("53{:02x}{}", "key000".len(), hex::encode("key000"))).unwrap();
    let segment = v2_put_frame(&encoded, b"scoped-update", 1);
    std::fs::write(fx.root.join("shard_0.wal.000001"), &segment).unwrap();

    // Table directory root is vpid 1 on every shard (vpid 0 MetaPage, 1 dir,
    // 2 table root).
    let mut shard0 = read_page(&fx.root, 0, 1);
    shard0[8..10].copy_from_slice(&u16::MAX.to_le_bytes());
    write_page(&fx.root, 0, 1, &shard0);

    let mut shard1 = read_page(&fx.root, 1, 1);
    shard1[0x18..0x20].copy_from_slice(&999u64.to_le_bytes());
    write_page(&fx.root, 1, 1, &shard1);

    let (stdout, stderr, code) = run_scan(
        &fx.root,
        &["--json", "merge", "2", "-f", "json", "--include-wal"],
    );
    assert_eq!(
        code, 0,
        "decodable entries must still resolve the table: {stderr}"
    );
    assert!(
        stderr.contains("damaged catalog only partially maps root vpid 2 to app.kv"),
        "partial catalog resolution warning expected: {stderr}"
    );
    assert_eq!(summary_row(&stdout)["wal_puts"], 1, "WAL put must apply");

    let (rescue_out, _stderr, code) = run_scan(&fx.root, &["--json", "rescue"]);
    assert_eq!(code, 0);
    assert!(
        json_rows(&rescue_out)
            .iter()
            .any(|v| { v["event"] == "rescue_table" && v["db"] == "app" && v["table"] == "kv" }),
        "rescue must still list app.kv: {rescue_out}"
    );
}

/// A readable catalog with no owner for the exported root must not silently
/// accept an explicit scope: replaying the wrong table's WAL is exactly the
/// cross-table leak this scoping prevents.
#[test]
fn merge_warns_when_readable_catalog_has_no_owner_for_root() {
    let fx = setup_fixture();
    let mut leaf = page::leaf_new();
    let mut value = [0u8; 16];
    value[0..8].copy_from_slice(&999u64.to_le_bytes());
    value[8] = 1; // segment_v2
    value[9..11].copy_from_slice(&(16_384u16).to_le_bytes());
    page::leaf_insert(&mut leaf, b"other", &value).expect("insert other");
    page::page_set_vpid(&mut leaf, 1);
    page::page_set_checksum(&mut leaf);
    for shard in 0..2 {
        write_page(&fx.root, shard, 1, &leaf);
    }

    let (stdout, stderr, code) = run_scan(
        &fx.root,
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
    assert_eq!(code, 0, "explicit scope should still run: {stderr}");
    assert!(
        stderr.contains("lists no table with root vpid 2"),
        "missing owner warning expected: {stderr}"
    );
    assert!(summary_row(&stdout).is_object());

    let (_stdout, stderr, code) = run_scan(
        &fx.root,
        &["--json", "merge", "2", "-f", "json", "--include-wal"],
    );
    assert_eq!(code, 2, "auto-resolution must fail when no owner matches");
    assert!(
        stderr.contains("cannot resolve which table owns root vpid"),
        "unexpected stderr: {stderr}"
    );
}
