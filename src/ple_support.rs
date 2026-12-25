//! Light first-class wrapper over the `ple` crate re-exported by `nexusdb`.
//!
//! The root crate re-exports the whole `ple` module (`nexusdb::ple`) and this
//! wrapper adds a small `PleTable` handle with `stats()`, while keeping the
//! existing `.ple` v1 format and zero-copy `PleImage` reads unchanged.

use std::path::{Path, PathBuf};

use ple::{OpenOptions, PleError, PleImage, RowLayout};

/// Snapshot of a mapped `.ple` image (no data copy; metadata only).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PleStats {
    pub path: Option<PathBuf>,
    pub rows: u32,
    pub layers: u16,
    pub dim: u32,
    pub vocab: u32,
    pub layer_bytes: u32,
    pub stride: u32,
    pub generation: u64,
    pub layout: RowLayout,
    pub locked: bool,
    pub file_bytes: u64,
}

/// First-class PLE table handle for engine/runtime use.
///
/// `PleTable` is a thin wrapper around [`ple::PleImage`]: reads (`token`,
/// `layer`) borrow mmap bytes with no allocation, `prefetch_token(s)` issues
/// software prefetches, `warmup()` touches mapped pages, and `verify_data_crc`
/// validates the optional data-region CRC32C.
pub struct PleTable {
    image: PleImage,
    path: Option<PathBuf>,
    file_bytes: u64,
}

impl std::fmt::Debug for PleTable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PleTable")
            .field("path", &self.path)
            .field("rows", &self.image.rows())
            .field("layers", &self.image.layers())
            .field("dim", &self.image.dim())
            .field("file_bytes", &self.file_bytes)
            .finish()
    }
}

impl PleTable {
    /// Open and validate a `.ple` image with default mmap options.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, PleError> {
        Self::open_with(path, OpenOptions::default())
    }

    /// Open with explicit `MAP_POPULATE` / hugepage / mlock options.
    pub fn open_with(path: impl AsRef<Path>, opts: OpenOptions) -> Result<Self, PleError> {
        let path_ref = path.as_ref();
        let file_bytes = std::fs::metadata(path_ref)?.len();
        let image = PleImage::open(path_ref, opts)?;
        Ok(Self {
            image,
            path: Some(path_ref.to_path_buf()),
            file_bytes,
        })
    }

    /// Wrap an already-open `PleImage` (e.g. from the `ple` crate directly).
    pub fn from_image(image: PleImage) -> Self {
        let file_bytes = image.header().expected_file_len().unwrap_or(0);
        Self {
            image,
            path: None,
            file_bytes,
        }
    }

    pub fn image(&self) -> &PleImage {
        &self.image
    }

    pub fn into_image(self) -> PleImage {
        self.image
    }

    /// Borrow all layers of one token (no copy, no padding tail).
    pub fn token(&self, token: u32) -> Result<&[u8], PleError> {
        self.image.token(token)
    }

    /// Borrow one layer of one token (no copy). Same `(token, layer)` order as
    /// [`PleImage::layer`].
    pub fn layer(&self, token: u32, layer: u16) -> Result<&[u8], PleError> {
        self.image.layer(token, layer)
    }

    pub fn prefetch_token(&self, token: u32) {
        self.image.prefetch_token(token);
    }

    pub fn prefetch_tokens(&self, tokens: &[u32]) {
        self.image.prefetch_tokens(tokens);
    }

    /// Touch every mapped page; returns the number of touched pages (0 for an
    /// owned in-memory image).
    pub fn warmup(&self) -> usize {
        self.image.warmup()
    }

    pub fn verify_data_crc(&self) -> Result<(), PleError> {
        self.image.verify_data_crc()
    }

    pub fn is_locked(&self) -> bool {
        self.image.is_locked()
    }

    pub fn generation(&self) -> u64 {
        self.image.generation()
    }

    pub fn rows(&self) -> u32 {
        self.image.rows()
    }

    pub fn layers(&self) -> u16 {
        self.image.layers()
    }

    pub fn dim(&self) -> u32 {
        self.image.dim()
    }

    pub fn layer_bytes(&self) -> u32 {
        self.image.layer_bytes()
    }

    pub fn stride(&self) -> u32 {
        self.image.stride()
    }

    pub fn vocab(&self) -> u32 {
        self.image.vocab()
    }

    pub fn layout(&self) -> RowLayout {
        self.image.layout()
    }

    /// Metadata stats snapshot; does not allocate or copy tensor bytes.
    pub fn stats(&self) -> PleStats {
        PleStats {
            path: self.path.clone(),
            rows: self.image.rows(),
            layers: self.image.layers(),
            dim: self.image.dim(),
            vocab: self.image.vocab(),
            layer_bytes: self.image.layer_bytes(),
            stride: self.image.stride(),
            generation: self.image.generation(),
            layout: self.image.layout(),
            locked: self.image.is_locked(),
            file_bytes: self.file_bytes,
        }
    }
}
