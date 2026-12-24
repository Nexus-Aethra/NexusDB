use std::fs::{File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use super::format::{HEADER_LEN, SegmentHeader};

pub(super) fn seg_path(dir: &Path, shard_id: u32, seq: u64) -> PathBuf {
    dir.join(format!("shard_{shard_id}.wal.{seq:06}"))
}

pub(super) fn segment_seq(path: &Path) -> Option<u64> {
    let name = path.file_name()?.to_str()?;
    let (_, suffix) = name.rsplit_once(".wal.")?;
    suffix.parse().ok()
}

pub(super) fn sync_dir(dir: &Path) -> io::Result<()> {
    #[cfg(unix)]
    {
        File::open(dir)?.sync_all()
    }
    #[cfg(not(unix))]
    {
        let _ = dir;
        Ok(())
    }
}

/// List existing WAL segments in ascending sequence order. Missing directory
/// means no segments; unreadable directories and duplicate sequence numbers are
/// returned as errors instead of silently looking empty.
pub(super) fn existing_segments(dir: &Path, shard_id: u32) -> io::Result<Vec<PathBuf>> {
    let prefix = format!("shard_{shard_id}.wal.");
    let entries = match std::fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(err) => return Err(err),
    };
    let mut segs: Vec<(u64, PathBuf)> = Vec::new();
    for entry in entries {
        let entry = entry?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        let Some(suffix) = name.strip_prefix(&prefix) else {
            continue;
        };
        let Ok(seq) = suffix.parse::<u64>() else {
            continue;
        };
        segs.push((seq, entry.path()));
    }
    segs.sort();
    for pair in segs.windows(2) {
        if pair[0].0 == pair[1].0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("duplicate WAL segment sequence {}", pair[0].0),
            ));
        }
    }
    Ok(segs.into_iter().map(|(_, path)| path).collect())
}

/// Create a fresh v3 segment (header magic/version/shard/seq + checksum) and
/// make its directory entry durable. An empty or header-only file left by a
/// failed rotation may be reused only if its header matches this shard/seq.
pub(super) fn open_new_segment(dir: &Path, shard_id: u32, seq: u64) -> io::Result<File> {
    let path = seg_path(dir, shard_id, seq);
    let expected = SegmentHeader { shard_id, seq };
    let header = expected.encode();
    let (mut file, created) = match OpenOptions::new()
        .create_new(true)
        .read(true)
        .write(true)
        .open(&path)
    {
        Ok(file) => (file, true),
        Err(err) if err.kind() == io::ErrorKind::AlreadyExists => {
            let mut existing = OpenOptions::new().read(true).write(true).open(&path)?;
            let len = existing.metadata()?.len();
            let reusable = if len == 0 {
                true
            } else if len == HEADER_LEN as u64 {
                let mut bytes = [0u8; HEADER_LEN];
                existing.read_exact(&mut bytes)?;
                SegmentHeader::decode(&bytes).is_ok_and(|header| header == expected)
            } else {
                false
            };
            if !reusable {
                return Err(io::Error::new(
                    io::ErrorKind::AlreadyExists,
                    format!("WAL segment {} already contains data", path.display()),
                ));
            }
            existing.seek(SeekFrom::Start(0))?;
            (existing, false)
        }
        Err(err) => return Err(err),
    };
    file.seek(SeekFrom::Start(0))?;
    file.write_all(&header)?;
    // The first record fsync persists header+records together; an empty
    // segment lost before that fsync is harmless (v2-empty / torn tail).
    if let Err(err) = sync_dir(dir) {
        drop(file);
        if created {
            let _ = std::fs::remove_file(&path);
            let _ = sync_dir(dir);
        }
        return Err(err);
    }
    Ok(file)
}

pub(super) fn remove_one(path: &Path) -> io::Result<bool> {
    match std::fs::remove_file(path) {
        Ok(()) => Ok(true),
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(err) => Err(err),
    }
}

/// Remove segments in order, stopping at the first failure so the remaining
/// suffix stays contiguous for the next replay attempt.
pub(super) fn remove_ordered(paths: &[PathBuf], dir: &Path) -> io::Result<()> {
    let mut removed_any = false;
    for path in paths {
        match remove_one(path) {
            Ok(removed) => removed_any |= removed,
            Err(err) => {
                if removed_any {
                    let _ = sync_dir(dir);
                }
                return Err(io::Error::new(
                    err.kind(),
                    format!("failed to remove WAL segment {}: {err}", path.display()),
                ));
            }
        }
    }
    if removed_any {
        sync_dir(dir)?;
    }
    Ok(())
}
