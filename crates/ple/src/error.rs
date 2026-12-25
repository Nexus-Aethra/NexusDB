use std::io;

/// Errors returned by the `ple` crate.
#[derive(Debug, thiserror::Error)]
pub enum PleError {
    #[error("io error: {0}")]
    Io(#[from] io::Error),
    #[error("bad magic: {0:?}")]
    BadMagic([u8; 4]),
    #[error("unsupported version: {0}")]
    UnsupportedVersion(u16),
    #[error("corrupt header: {0}")]
    CorruptHeader(String),
    #[error("invalid layout: {0}")]
    InvalidLayout(String),
    #[error("unsupported quant code: {0}")]
    UnsupportedQuant(u16),
    #[error("unsupported platform")]
    UnsupportedPlatform,
    #[error("import error: {0}")]
    Import(String),
    #[error("token id {0} out of range (rows={1})")]
    TokenOutOfRange(u32, u32),
    #[error("layer {0} out of range (layers={1})")]
    LayerOutOfRange(u16, u16),
    #[error("file size mismatch: expected {expected} bytes, got {actual}")]
    SizeMismatch { expected: u64, actual: u64 },
    #[error("data crc mismatch: expected {expected:#010x}, got {actual:#010x}")]
    DataCrcMismatch { expected: u32, actual: u32 },
    #[error("row count exceeded: table declares {expected} rows")]
    RowCountExceeded { expected: u32 },
    #[error("row size mismatch: expected {expected} bytes, got {actual}")]
    RowSizeMismatch { expected: usize, actual: usize },
    #[error("row count mismatch: expected {expected} rows, got {actual}")]
    RowCountMismatch { expected: u32, actual: u32 },
}
