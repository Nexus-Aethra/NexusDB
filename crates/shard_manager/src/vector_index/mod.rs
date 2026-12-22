//! Vector search primitives, compute contract and shared types.

mod compute;
mod types;

pub use compute::{ComputeBackend, CpuComputeBackend, TopKMatch};
pub use storage::vector::{ArenaLocation, VectorId, VectorRef};
pub use types::{
    Candidate, FLAT_ALGORITHM, FLAT_INDEX_VERSION, IndexError, IndexMetadata, IndexSearchRequest,
    VectorIndex, decode_vector_ref, encode_vector_ref,
};
