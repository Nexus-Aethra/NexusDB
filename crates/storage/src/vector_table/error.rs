//! Errors and result types for vector table storage.

/// Errors from vector table storage.
#[derive(Debug, thiserror::Error)]
pub enum VectorTableError {
    #[error("vector table io error: {0}")]
    Io(#[from] std::io::Error),
    #[error("corrupt vector table: {0}")]
    Corrupt(String),
    #[error("invalid vector codec: {0}")]
    Codec(String),
    #[error("vector dimension mismatch: expected {expected}, got {actual}")]
    DimensionMismatch { expected: usize, actual: usize },
    #[error("vector metric mismatch: expected {expected:?}, got {actual:?}")]
    MetricMismatch {
        expected: crate::vector::VectorMetric,
        actual: crate::vector::VectorMetric,
    },
    #[error("vector schema mismatch: {0}")]
    SchemaMismatch(String),
    #[error("vector contains a non-finite value")]
    NonFiniteInput,
    #[error("vector record does not fit in the active extent")]
    ActiveFull,
    #[error("stale vector generation: expected {expected}, got {actual}")]
    StaleGeneration { expected: u64, actual: u64 },
}
