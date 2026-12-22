//! Embedded vector API helpers.
//!
//! Point keys use `vec:{scope}:{id}`.  A scope is the affinity domain shared by
//! every point in one logical collection; ids may contain additional colons.

use shard_manager::{ComputeBackend, CpuComputeBackend, IndexError};
use storage::vector::VectorError as CodecError;

pub use storage::vector::{OwnedVector, VectorDtype, VectorMeta, VectorMetric};
pub use storage::vector_table::VectorIndexType;

/// One exact-search hit.  `id` is the point-key suffix without `vec:{scope}:`.
#[derive(Debug, Clone, PartialEq)]
pub struct VectorMatch {
    pub id: Vec<u8>,
    pub score: f32,
}

/// Validation and routing errors exposed by the embedded vector API.
#[derive(Debug, thiserror::Error)]
pub enum VectorError {
    #[error("invalid vector key: expected vec:{{scope}}:{{id}} with non-empty scope and id")]
    InvalidKey,
    #[error("vector scope must not be empty")]
    EmptyScope,
    #[error("VECSEARCH requires a single scope prefix vec:{{scope}}:")]
    InvalidSearchPrefix,
    #[error("vector dimension must be greater than zero")]
    InvalidDim,
    #[error("vector search k must be greater than zero")]
    InvalidK,
    #[error("vector value count mismatch: dimension {dim} requires {dim} values, got {actual}")]
    InvalidLength { dim: u32, actual: usize },
    #[error("vector values must be finite")]
    NonFinite,
    #[error("unsupported vector metric; expected L2, IP, or COSINE")]
    UnsupportedMetric,
    #[error("VECSEARCH requires affinity routing with domain depth 2 and ':' separator")]
    RequiresAffinity,
    #[error("vector scope is not valid UTF-8")]
    InvalidScope,
    #[error("vector search candidate is missing")]
    MissingCandidate,
    #[error(transparent)]
    Index(#[from] IndexError),
    #[error(transparent)]
    Codec(#[from] CodecError),
}

/// Parses a point key into `(scope, id)`.
pub fn parse_point_key(key: &[u8]) -> Result<(&[u8], &[u8]), VectorError> {
    let rest = key.strip_prefix(b"vec:").ok_or(VectorError::InvalidKey)?;
    let split = rest
        .iter()
        .position(|&byte| byte == b':')
        .ok_or(VectorError::InvalidKey)?;
    let (scope, id) = rest.split_at(split);
    let id = &id[1..];
    if scope.is_empty() {
        return Err(VectorError::EmptyScope);
    }
    if id.is_empty() {
        return Err(VectorError::InvalidKey);
    }
    Ok((scope, id))
}

/// Parses the single-scope prefix accepted by VECSEARCH.
pub fn parse_search_prefix(prefix: &[u8]) -> Result<&[u8], VectorError> {
    let rest = prefix
        .strip_prefix(b"vec:")
        .ok_or(VectorError::InvalidSearchPrefix)?;
    let scope = rest
        .strip_suffix(b":")
        .ok_or(VectorError::InvalidSearchPrefix)?;
    if scope.is_empty() {
        return Err(VectorError::EmptyScope);
    }
    if scope.contains(&b':') {
        return Err(VectorError::InvalidSearchPrefix);
    }
    Ok(scope)
}

/// Parses the wire metric names accepted by PUTVEC and VECSEARCH.
pub fn parse_metric(metric: &[u8]) -> Result<VectorMetric, VectorError> {
    if metric.eq_ignore_ascii_case(b"L2") {
        Ok(VectorMetric::L2)
    } else if metric.eq_ignore_ascii_case(b"IP") {
        Ok(VectorMetric::InnerProduct)
    } else if metric.eq_ignore_ascii_case(b"COSINE") {
        Ok(VectorMetric::Cosine)
    } else {
        Err(VectorError::UnsupportedMetric)
    }
}

/// Stable wire name for a metric.
pub fn metric_name(metric: VectorMetric) -> &'static str {
    match metric {
        VectorMetric::L2 => "L2",
        VectorMetric::InnerProduct => "IP",
        VectorMetric::Cosine => "COSINE",
    }
}

/// Validates the shared dimension/value-count contract.
pub fn validate_values(dim: u32, values: &[f32]) -> Result<(), VectorError> {
    if dim == 0 {
        return Err(VectorError::InvalidDim);
    }
    if values.len() != dim as usize {
        return Err(VectorError::InvalidLength {
            dim,
            actual: values.len(),
        });
    }
    if values.iter().any(|value| !value.is_finite()) {
        return Err(VectorError::NonFinite);
    }
    Ok(())
}

/// Encodes a canonical vector payload for the shared vector BatchOp API.
pub fn encode_payload(meta: &VectorMeta, values: &[f32]) -> Result<Vec<u8>, VectorError> {
    validate_values(meta.dim, values)?;
    Ok(storage::vector::try_encode(meta, values)?)
}

/// Decodes a canonical vector payload returned by the shared vector API.
pub fn decode_payload(payload: &[u8]) -> Result<OwnedVector, VectorError> {
    Ok(storage::vector::decode(payload)?.to_owned())
}

/// Converts a byte scope to the UTF-8 string required by BatchOp.
pub fn scope_string(scope: &[u8]) -> Result<String, VectorError> {
    std::str::from_utf8(scope)
        .map(str::to_owned)
        .map_err(|_| VectorError::InvalidScope)
}

/// Rebuilds the public point key from its scope and id suffix.
pub fn point_key(scope: &str, id: &[u8]) -> Vec<u8> {
    let mut key = Vec::with_capacity(4 + scope.len() + 1 + id.len());
    key.extend_from_slice(b"vec:");
    key.extend_from_slice(scope.as_bytes());
    key.push(b':');
    key.extend_from_slice(id);
    key
}

/// Computes the public score from a canonical candidate payload.
/// L2 returns distance; IP and cosine return similarity-style scores.
pub fn candidate_score(
    metric: VectorMetric,
    query: &[f32],
    candidate: &OwnedVector,
) -> Result<f32, VectorError> {
    if candidate.values.len() != query.len() {
        return Err(VectorError::InvalidLength {
            dim: candidate.meta.dim,
            actual: query.len(),
        });
    }
    let distance = CpuComputeBackend.distance(query, &candidate.values, metric)?;
    Ok(match metric {
        VectorMetric::L2 => distance,
        VectorMetric::InnerProduct => -distance,
        VectorMetric::Cosine => 1.0 - distance,
    })
}

/// Returns the unique shard for a scope after proving the active route is the
/// required two-segment colon affinity domain.
pub fn affinity_shard(
    db: &str,
    table: &str,
    scope: &[u8],
    num_shards: usize,
) -> Result<usize, VectorError> {
    let routing = shard_manager::active_routing();
    if routing.policy != shard_manager::RoutingPolicy::Affinity
        || routing.domain_depth != 2
        || routing.separator != b':'
    {
        return Err(VectorError::RequiresAffinity);
    }
    let mut domain = b"vec:".to_vec();
    domain.extend_from_slice(scope);
    let mut probe = domain.clone();
    probe.extend_from_slice(b":probe");
    if routing.domain_of(&probe) != domain.as_slice() {
        return Err(VectorError::RequiresAffinity);
    }
    Ok(shard_manager::route_with(
        routing, db, table, &domain, num_shards,
    ))
}
