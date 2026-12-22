//! Shared vector search types and errors.

use storage::vector::VectorMetric;
pub use storage::vector::{VectorId, VectorRef};

/// Human-readable algorithm name stored in `IndexMetadata`.
pub const FLAT_ALGORITHM: &str = "flat";
/// Version of the flat index implementation.
pub const FLAT_INDEX_VERSION: u32 = 1;

/// Encodes the fixed 16B legacy vector-directory value.
pub fn encode_vector_ref(vector_ref: VectorRef) -> [u8; 16] {
    let mut out = [0u8; 16];
    out[..8].copy_from_slice(&vector_ref.vector_id.to_le_bytes());
    out[8..].copy_from_slice(&vector_ref.generation.to_le_bytes());
    out
}

/// Decodes a fixed 16B legacy vector-directory value.
pub fn decode_vector_ref(bytes: &[u8]) -> Result<VectorRef, IndexError> {
    if bytes.len() != 16 {
        return Err(IndexError::InvalidVectorRef {
            actual: bytes.len(),
        });
    }
    Ok(VectorRef {
        vector_id: u64::from_le_bytes(bytes[..8].try_into().expect("8B vector id")),
        generation: u64::from_le_bytes(bytes[8..].try_into().expect("8B generation")),
    })
}

/// One search hit, including the backend distance/score.
#[derive(Debug, Clone, PartialEq)]
pub struct Candidate {
    pub vector_id: VectorId,
    pub generation: u64,
    pub key: Vec<u8>,
    pub distance: f32,
    /// Client-facing score: L2 distance, positive dot product, or cosine similarity.
    pub score: f32,
}

/// Metadata describing one scope index.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexMetadata {
    pub scope: String,
    pub algorithm: String,
    pub indexed_epoch: u64,
    pub version: u32,
}

/// A single-query exact search request.
#[derive(Debug, Clone, PartialEq)]
pub struct IndexSearchRequest {
    pub scope: String,
    pub query: Vec<f32>,
    pub metric: VectorMetric,
    pub k: usize,
}

impl IndexSearchRequest {
    pub fn new(scope: String, query: Vec<f32>, metric: VectorMetric, k: usize) -> Self {
        Self {
            scope,
            query,
            metric,
            k,
        }
    }
}

/// Errors returned by vector index and storage operations.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum IndexError {
    #[error("invalid vector codec: {0}")]
    InvalidCodec(String),
    #[error("invalid vector ref: expected 16 bytes, got {actual}")]
    InvalidVectorRef { actual: usize },
    #[error("vector dimension mismatch: expected {expected}, got {actual}")]
    DimensionMismatch { expected: usize, actual: usize },
    #[error("vector schema mismatch: {0}")]
    SchemaMismatch(String),
    #[error("vector metric mismatch: expected {expected:?}, got {actual:?}")]
    MetricMismatch {
        expected: VectorMetric,
        actual: VectorMetric,
    },
    #[error("invalid vector query: {0}")]
    InvalidQuery(String),
    #[error("vector contains a non-finite value")]
    NonFiniteInput,
    #[error("compute backend produced a non-finite distance")]
    NonFiniteDistance,
    #[error("cosine distance is undefined for a zero-norm vector")]
    ZeroNormCosine,
    #[error("invalid compute request: {0}")]
    InvalidComputeRequest(String),
    #[error("vector not found: id={0} generation={1}")]
    NotFound(VectorId, u64),
    #[error("vector storage is inconsistent: {0}")]
    Arena(String),
    #[error("stale index epoch: start={start_epoch}, end={end_epoch}")]
    Stale { start_epoch: u64, end_epoch: u64 },
    #[error("storage error: {0}")]
    Storage(String),
}

/// Stable index contract used by callers that do not need table mutation.
pub trait VectorIndex {
    fn search(&self, request: &IndexSearchRequest) -> Result<Vec<Candidate>, IndexError>;
    fn metadata(&self) -> IndexMetadata;
}
