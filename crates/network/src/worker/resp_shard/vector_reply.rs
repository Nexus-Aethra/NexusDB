// GETVEC/VECSEARCH RESP 回包编码。
use super::super::*;

/// GETVEC wire reply: flat bulk array
/// `[dim, metric, model_id, model_version, f32...]`.
pub(super) fn encode_getvec(codec: &RespCodec, payload: &[u8]) -> Vec<u8> {
    let vector = match storage::vector::decode(payload) {
        Ok(vector) => vector,
        Err(error) => return codec.encode_error(&format!("ERR_CORRUPT_VECTOR: {error}")),
    };
    let values = vector.to_vec();
    let metric = match vector.meta.metric {
        Some(storage::vector::VectorMetric::L2) => "L2",
        Some(storage::vector::VectorMetric::InnerProduct) => "IP",
        Some(storage::vector::VectorMetric::Cosine) => "COSINE",
        None => "NONE",
    };
    let mut out = format!("*{}\r\n", 4 + values.len()).into_bytes();
    out.extend_from_slice(&codec.encode_bulk(vector.meta.dim.to_string().as_bytes()));
    out.extend_from_slice(&codec.encode_bulk(metric.as_bytes()));
    out.extend_from_slice(&codec.encode_bulk(vector.meta.model_id.as_bytes()));
    out.extend_from_slice(&codec.encode_bulk(vector.meta.model_version.as_bytes()));
    for value in values {
        out.extend_from_slice(&codec.encode_bulk(value.to_string().as_bytes()));
    }
    out
}

/// VECSEARCH wire reply: an array of `[id, score]` pairs.
pub(super) fn encode_vecsearch_results(
    codec: &RespCodec,
    candidates: &[shard_manager::Candidate],
) -> Vec<u8> {
    if candidates.is_empty() {
        return codec.encode_empty_array();
    }
    let mut out = format!("*{}\r\n", candidates.len()).into_bytes();
    for candidate in candidates {
        out.extend_from_slice(b"*2\r\n");
        out.extend_from_slice(&codec.encode_bulk(&candidate.key));
        out.extend_from_slice(&codec.encode_bulk(candidate.score.to_string().as_bytes()));
    }
    out
}
