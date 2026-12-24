use std::io::{self, Write};
use std::path::{Path, PathBuf};

use super::record::crc32;
use super::segment_fs;

const MANIFEST_MAGIC: [u8; 8] = *b"NXWALMF\0";
const MANIFEST_VERSION: u16 = 1;
const MANIFEST_LEN: usize = 28;

fn manifest_path(dir: &Path, shard_id: u32) -> PathBuf {
    dir.join(format!("shard_{shard_id}.wal-manifest"))
}

fn encode(shard_id: u32, checkpoint_lsn: u64) -> [u8; MANIFEST_LEN] {
    let mut out = [0u8; MANIFEST_LEN];
    out[0..8].copy_from_slice(&MANIFEST_MAGIC);
    out[8..10].copy_from_slice(&MANIFEST_VERSION.to_le_bytes());
    out[10..12].copy_from_slice(&0u16.to_le_bytes());
    out[12..16].copy_from_slice(&shard_id.to_le_bytes());
    out[16..24].copy_from_slice(&checkpoint_lsn.to_le_bytes());
    let crc = crc32(&out[0..24]);
    out[24..28].copy_from_slice(&crc.to_le_bytes());
    out
}

fn decode(bytes: &[u8], expected_shard: u32) -> Result<u64, &'static str> {
    if bytes.len() != MANIFEST_LEN {
        return Err("invalid WAL manifest length");
    }
    if bytes[0..8] != MANIFEST_MAGIC {
        return Err("invalid WAL manifest magic");
    }
    let version = u16::from_le_bytes(bytes[8..10].try_into().unwrap());
    if version != MANIFEST_VERSION {
        return Err("unsupported WAL manifest version");
    }
    let shard_id = u32::from_le_bytes(bytes[12..16].try_into().unwrap());
    if shard_id != expected_shard {
        return Err("WAL manifest shard id mismatch");
    }
    let stored = u32::from_le_bytes(bytes[24..28].try_into().unwrap());
    if stored != crc32(&bytes[0..24]) {
        return Err("WAL manifest checksum mismatch");
    }
    Ok(u64::from_le_bytes(bytes[16..24].try_into().unwrap()))
}

/// Load the durable checkpoint watermark (0 when no manifest exists yet).
pub(super) fn load(dir: &Path, shard_id: u32) -> io::Result<u64> {
    let path = manifest_path(dir, shard_id);
    match std::fs::read(&path) {
        Ok(bytes) => decode(&bytes, shard_id).map_err(|reason| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!("WAL manifest {} invalid: {reason}", path.display()),
            )
        }),
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(0),
        Err(err) => Err(err),
    }
}

/// Atomically persist the checkpoint watermark (tmp file + fsync + rename +
/// directory fsync). Returns without writing when the watermark did not move.
pub(crate) fn persist(dir: &Path, shard_id: u32, checkpoint_lsn: u64) -> io::Result<()> {
    let current = load(dir, shard_id)?;
    if checkpoint_lsn <= current {
        return Ok(());
    }
    std::fs::create_dir_all(dir)?;
    let tmp = dir.join(format!("shard_{shard_id}.wal-manifest.tmp"));
    let final_path = manifest_path(dir, shard_id);
    let bytes = encode(shard_id, checkpoint_lsn);
    let mut file = std::fs::OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(true)
        .open(&tmp)?;
    file.write_all(&bytes)?;
    file.sync_data()?;
    drop(file);
    if let Err(err) = std::fs::rename(&tmp, &final_path) {
        let _ = std::fs::remove_file(&tmp);
        return Err(err);
    }
    segment_fs::sync_dir(dir)
}
