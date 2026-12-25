//! Streaming `.ple` writer.

use std::fs::{File, OpenOptions as FsOpenOptions};
use std::io::{BufWriter, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use crate::crc::Crc32c;
use crate::error::PleError;
use crate::header::{DATA_OFFSET, PleHeader};

/// Streaming builder that writes a `.ple` file through a temporary file and
/// atomically renames it into place on [`PleBuilder::finish`].
pub struct PleBuilder {
    final_path: PathBuf,
    tmp_path: PathBuf,
    writer: Option<BufWriter<File>>,
    header: PleHeader,
    crc: Crc32c,
    rows_written: u32,
    payload_len: usize,
    padding_len: usize,
    finished: bool,
}

impl PleBuilder {
    pub fn create(path: impl AsRef<Path>, header: PleHeader) -> Result<Self, PleError> {
        header.validate()?;
        let final_path = path.as_ref().to_path_buf();
        let mut created: Option<(PathBuf, File)> = None;
        for _ in 0..64 {
            let candidate = tmp_path_for(&final_path)?;
            match FsOpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&candidate)
            {
                Ok(file) => {
                    created = Some((candidate, file));
                    break;
                }
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
                Err(e) => return Err(e.into()),
            }
        }
        let Some((tmp_path, mut file)) = created else {
            return Err(PleError::InvalidLayout(
                "could not create a unique temporary file".into(),
            ));
        };
        if let Err(e) = file.write_all(&[0u8; DATA_OFFSET]) {
            drop(file);
            let _ = std::fs::remove_file(&tmp_path);
            return Err(e.into());
        }
        let writer = BufWriter::with_capacity(1 << 20, file);
        Ok(Self {
            final_path,
            tmp_path,
            writer: Some(writer),
            crc: Crc32c::new(),
            rows_written: 0,
            payload_len: header.payload_len() as usize,
            padding_len: header.padding_len() as usize,
            header,
            finished: false,
        })
    }

    pub fn rows_written(&self) -> u32 {
        self.rows_written
    }

    /// Append one token payload (`layers * layer_bytes` bytes).
    pub fn write_row(&mut self, row: &[u8]) -> Result<(), PleError> {
        if self.rows_written >= self.header.rows {
            return Err(PleError::RowCountExceeded {
                expected: self.header.rows,
            });
        }
        if row.len() != self.payload_len {
            return Err(PleError::RowSizeMismatch {
                expected: self.payload_len,
                actual: row.len(),
            });
        }
        let writer = self
            .writer
            .as_mut()
            .ok_or_else(|| PleError::InvalidLayout("builder already finished".into()))?;
        writer.write_all(row)?;
        self.crc.update(row);
        if self.padding_len > 0 {
            let zeros = [0u8; 64];
            writer.write_all(&zeros[..self.padding_len])?;
            self.crc.update(&zeros[..self.padding_len]);
        }
        self.rows_written += 1;
        Ok(())
    }

    /// Rewrite the header with the data CRC, sync, and atomically rename.
    pub fn finish(mut self) -> Result<PleHeader, PleError> {
        if self.rows_written != self.header.rows {
            return Err(PleError::RowCountMismatch {
                expected: self.header.rows,
                actual: self.rows_written,
            });
        }
        let mut writer = self
            .writer
            .take()
            .ok_or_else(|| PleError::InvalidLayout("builder already finished".into()))?;
        writer.flush()?;
        let mut file = writer
            .into_inner()
            .map_err(|e| PleError::Io(e.into_error()))?;
        let mut header = self.header;
        header.data_crc32c = self.crc.finish();
        file.seek(SeekFrom::Start(0))?;
        file.write_all(&header.encode())?;
        file.flush()?;
        file.sync_all()?;
        drop(file);
        std::fs::rename(&self.tmp_path, &self.final_path)?;
        self.finished = true;
        sync_parent_dir(&self.final_path)?;
        Ok(header)
    }
}

impl Drop for PleBuilder {
    fn drop(&mut self) {
        if !self.finished {
            let _ = std::fs::remove_file(&self.tmp_path);
        }
    }
}

static TMP_SEQ: AtomicU64 = AtomicU64::new(0);

fn tmp_path_for(final_path: &Path) -> Result<PathBuf, PleError> {
    let file_name = final_path
        .file_name()
        .and_then(|n| n.to_str())
        .ok_or_else(|| PleError::InvalidLayout("target path has no valid file name".into()))?;
    let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let tmp_name = format!(".{file_name}.{}.{seq}.tmp", std::process::id());
    Ok(final_path.with_file_name(tmp_name))
}

#[cfg(unix)]
fn sync_parent_dir(path: &Path) -> Result<(), PleError> {
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let dir = File::open(parent)?;
    match dir.sync_all() {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == std::io::ErrorKind::InvalidInput => Ok(()),
        Err(e) => Err(e.into()),
    }
}

#[cfg(not(unix))]
fn sync_parent_dir(_path: &Path) -> Result<(), PleError> {
    Ok(())
}
