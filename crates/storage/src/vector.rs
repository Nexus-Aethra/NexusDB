//! Canonical vector layout codec.
//!
//! The v1 layout is `nexus.vec.f32.aos.v1`: a little-endian, CRC-protected
//! fixed header followed by model metadata, zero padding, and contiguous f32
//! values. Decoding is zero-copy over the payload bytes; `VectorView::to_owned`
//! performs the safe, alignment-independent conversion to `Vec<f32>`.

use crate::wal::crc32;

/// Stable layout name stored by callers that need a textual identifier.
pub const LAYOUT_ID: &str = "nexus.vec.f32.aos.v1";
/// Numeric layout identifier used by the v1 binary header.
pub const LAYOUT_ID_CODE: u16 = 1;
/// Binary format version.
pub const VERSION: u16 = 1;
/// Magic bytes `NXV1` interpreted as a little-endian u32.
pub const MAGIC: u32 = u32::from_le_bytes(*b"NXV1");
/// Binary dtype identifier for f32.
pub const DTYPE_F32: u8 = 1;
/// `flags` bit indicating that payload values are normalized.
pub const FLAG_NORMALIZED: u8 = 0b0000_0001;
/// Header lengths and payload starts are aligned to this many bytes.
pub const HEADER_ALIGNMENT: usize = 8;
/// Size of the fixed header through `header_crc`.
pub const HEADER_FIXED_LEN: usize = 32;

const HEADER_CRC_OFFSET: usize = 28;
const MAX_HEADER_LEN: usize = u16::MAX as usize / HEADER_ALIGNMENT * HEADER_ALIGNMENT;

/// Vector element dtype.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum VectorDtype {
    #[default]
    F32,
}

/// Distance metric hint. `None` is the wire-format unknown value (0).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VectorMetric {
    L2,
    InnerProduct,
    Cosine,
}

/// Metadata preceding a canonical f32 vector payload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VectorMeta {
    pub dim: u32,
    pub dtype: VectorDtype,
    pub normalized: bool,
    pub metric: Option<VectorMetric>,
    pub model_id: String,
    pub model_version: String,
}

impl VectorMeta {
    /// Creates metadata for an unnormalized f32 vector with no model labels.
    pub fn new(dim: u32) -> Self {
        Self {
            dim,
            dtype: VectorDtype::F32,
            normalized: false,
            metric: None,
            model_id: String::new(),
            model_version: String::new(),
        }
    }
}

/// Encoding or decoding error for the canonical vector layout.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum VectorError {
    #[error("vector input is truncated: expected at least {expected} bytes, got {actual}")]
    Truncated { expected: usize, actual: usize },
    #[error("invalid vector magic: {actual:#010x}")]
    InvalidMagic { actual: u32 },
    #[error("unsupported vector format version: {actual}")]
    UnsupportedVersion { actual: u16 },
    #[error("unsupported vector layout id: {actual}")]
    UnsupportedLayout { actual: u16 },
    #[error("unsupported vector dtype: {actual}")]
    UnsupportedDtype { actual: u8 },
    #[error("vector dimension must be greater than zero")]
    ZeroDimension,
    #[error("vector dimension {dim} requires a payload too large for the format")]
    DimensionTooLarge { dim: u32 },
    #[error(
        "vector payload length mismatch: dimension {dim} requires {expected} bytes, got {actual}"
    )]
    PayloadLengthMismatch {
        dim: u32,
        expected: u64,
        actual: u32,
    },
    #[error("vector value count mismatch: dimension {dim} requires {dim} values, got {actual}")]
    ValueCountMismatch { dim: u32, actual: usize },
    #[error("vector header length {header_len} is not a multiple of 8")]
    InvalidHeaderAlignment { header_len: u16 },
    #[error("vector header length {header_len} does not cover {metadata_end} bytes of metadata")]
    HeaderTooShort {
        header_len: u16,
        metadata_end: usize,
    },
    #[error("vector header length {header_len} exceeds input length {actual}")]
    HeaderBeyondInput { header_len: u16, actual: usize },
    #[error("vector header CRC mismatch: stored {stored:#010x}, computed {computed:#010x}")]
    HeaderCrcMismatch { stored: u32, computed: u32 },
    #[error("vector flags contain unsupported bits: {actual:#04x}")]
    UnsupportedFlags { actual: u8 },
    #[error("vector reserved bytes must be zero")]
    NonZeroReserved,
    #[error("unknown vector metric hint: {actual}")]
    UnknownMetricHint { actual: u8 },
    #[error("vector {field} is not valid UTF-8")]
    InvalidUtf8 { field: &'static str },
    #[error("vector header padding must be zero (byte {offset})")]
    NonZeroPadding { offset: usize },
    #[error("vector metadata length {metadata_len} exceeds maximum header length {max}")]
    MetadataTooLarge { metadata_len: usize, max: usize },
    #[error("vector encoded length mismatch: expected {expected} bytes, got {actual}")]
    EncodedLengthMismatch { expected: usize, actual: usize },
    #[error("unable to allocate {bytes} bytes for vector encoding")]
    AllocationFailed { bytes: usize },
}

/// Borrowed view of a validated canonical vector.
#[derive(Debug, Clone, PartialEq)]
pub struct VectorView<'a> {
    pub meta: VectorMeta,
    /// Raw little-endian f32 payload bytes, beginning at `header_len`.
    pub payload: &'a [u8],
}

impl<'a> VectorView<'a> {
    /// Iterates over payload values without requiring the input to be f32-aligned.
    pub fn values(&self) -> impl ExactSizeIterator<Item = f32> + '_ {
        self.payload
            .as_chunks::<4>()
            .0
            .iter()
            .map(|bytes| f32::from_le_bytes(*bytes))
    }

    /// Copies the payload into an aligned `Vec<f32>`.
    pub fn to_vec(&self) -> Vec<f32> {
        self.values().collect()
    }

    /// Converts this borrowed view into an owned, aligned vector.
    pub fn to_owned(&self) -> OwnedVector {
        OwnedVector {
            meta: self.meta.clone(),
            values: self.to_vec(),
        }
    }
}

/// Owned canonical vector with an aligned f32 payload.
#[derive(Debug, Clone, PartialEq)]
pub struct OwnedVector {
    pub meta: VectorMeta,
    pub values: Vec<f32>,
}

impl OwnedVector {
    pub fn as_slice(&self) -> &[f32] {
        &self.values
    }

    pub fn vector(&self) -> &[f32] {
        self.as_slice()
    }
}

/// Encodes a canonical vector, panicking if metadata or values are invalid.
///
/// Use [`try_encode`] when inputs are not already trusted.
pub fn encode(meta: &VectorMeta, values: &[f32]) -> Vec<u8> {
    try_encode(meta, values).expect("invalid vector metadata or values")
}

/// Encodes a canonical vector after validating dimension, payload, and header sizes.
pub fn try_encode(meta: &VectorMeta, values: &[f32]) -> Result<Vec<u8>, VectorError> {
    if meta.dim == 0 {
        return Err(VectorError::ZeroDimension);
    }
    if values.len() != meta.dim as usize {
        return Err(VectorError::ValueCountMismatch {
            dim: meta.dim,
            actual: values.len(),
        });
    }
    let payload_len = u32::try_from(u64::from(meta.dim) * 4)
        .map_err(|_| VectorError::DimensionTooLarge { dim: meta.dim })?;

    let metadata_len = HEADER_FIXED_LEN
        .checked_add(meta.model_id.len())
        .and_then(|len| len.checked_add(meta.model_version.len()))
        .ok_or(VectorError::MetadataTooLarge {
            metadata_len: usize::MAX,
            max: MAX_HEADER_LEN,
        })?;
    if metadata_len > MAX_HEADER_LEN {
        return Err(VectorError::MetadataTooLarge {
            metadata_len,
            max: MAX_HEADER_LEN,
        });
    }
    let header_len = metadata_len.div_ceil(HEADER_ALIGNMENT) * HEADER_ALIGNMENT;
    let header_len_u16 = u16::try_from(header_len).map_err(|_| VectorError::MetadataTooLarge {
        metadata_len,
        max: MAX_HEADER_LEN,
    })?;
    let model_id_len =
        u16::try_from(meta.model_id.len()).map_err(|_| VectorError::MetadataTooLarge {
            metadata_len,
            max: MAX_HEADER_LEN,
        })?;
    let model_version_len =
        u16::try_from(meta.model_version.len()).map_err(|_| VectorError::MetadataTooLarge {
            metadata_len,
            max: MAX_HEADER_LEN,
        })?;
    let total_len = header_len
        .checked_add(payload_len as usize)
        .ok_or(VectorError::AllocationFailed { bytes: usize::MAX })?;

    let mut out = Vec::new();
    out.try_reserve_exact(total_len)
        .map_err(|_| VectorError::AllocationFailed { bytes: total_len })?;
    out.extend_from_slice(&MAGIC.to_le_bytes());
    out.extend_from_slice(&VERSION.to_le_bytes());
    out.extend_from_slice(&header_len_u16.to_le_bytes());
    out.extend_from_slice(&LAYOUT_ID_CODE.to_le_bytes());
    out.push(DTYPE_F32);
    out.push(if meta.normalized { FLAG_NORMALIZED } else { 0 });
    out.extend_from_slice(&meta.dim.to_le_bytes());
    out.push(match meta.metric {
        None => 0,
        Some(VectorMetric::L2) => 1,
        Some(VectorMetric::InnerProduct) => 2,
        Some(VectorMetric::Cosine) => 3,
    });
    out.extend_from_slice(&[0u8; 3]);
    out.extend_from_slice(&model_id_len.to_le_bytes());
    out.extend_from_slice(&model_version_len.to_le_bytes());
    out.extend_from_slice(&payload_len.to_le_bytes());
    let header_crc = crc32(&out[..HEADER_CRC_OFFSET]);
    out.extend_from_slice(&header_crc.to_le_bytes());
    out.extend_from_slice(meta.model_id.as_bytes());
    out.extend_from_slice(meta.model_version.as_bytes());
    out.resize(header_len, 0);
    for value in values {
        out.extend_from_slice(&value.to_le_bytes());
    }
    Ok(out)
}

/// Validates and decodes a canonical vector without copying its payload.
pub fn decode(bytes: &[u8]) -> Result<VectorView<'_>, VectorError> {
    if bytes.len() < HEADER_FIXED_LEN {
        return Err(VectorError::Truncated {
            expected: HEADER_FIXED_LEN,
            actual: bytes.len(),
        });
    }

    let magic = read_u32(bytes, 0);
    if magic != MAGIC {
        return Err(VectorError::InvalidMagic { actual: magic });
    }
    let version = read_u16(bytes, 4);
    if version != VERSION {
        return Err(VectorError::UnsupportedVersion { actual: version });
    }
    let layout_id = read_u16(bytes, 8);
    if layout_id != LAYOUT_ID_CODE {
        return Err(VectorError::UnsupportedLayout { actual: layout_id });
    }
    let dtype = bytes[10];
    if dtype != DTYPE_F32 {
        return Err(VectorError::UnsupportedDtype { actual: dtype });
    }
    let flags = bytes[11];
    if flags & !FLAG_NORMALIZED != 0 {
        return Err(VectorError::UnsupportedFlags { actual: flags });
    }
    let dim = read_u32(bytes, 12);
    let metric_hint = bytes[16];
    let metric = match metric_hint {
        0 => None,
        1 => Some(VectorMetric::L2),
        2 => Some(VectorMetric::InnerProduct),
        3 => Some(VectorMetric::Cosine),
        actual => return Err(VectorError::UnknownMetricHint { actual }),
    };
    if bytes[17..20].iter().any(|&byte| byte != 0) {
        return Err(VectorError::NonZeroReserved);
    }
    if dim == 0 {
        return Err(VectorError::ZeroDimension);
    }

    let model_id_len = read_u16(bytes, 20) as usize;
    let model_version_len = read_u16(bytes, 22) as usize;
    let payload_len = read_u32(bytes, 24);
    let expected_payload_len = u64::from(dim) * 4;
    if u64::from(payload_len) != expected_payload_len {
        return Err(VectorError::PayloadLengthMismatch {
            dim,
            expected: expected_payload_len,
            actual: payload_len,
        });
    }

    let metadata_end = HEADER_FIXED_LEN + model_id_len + model_version_len;
    let header_len = read_u16(bytes, 6) as usize;
    if !header_len.is_multiple_of(HEADER_ALIGNMENT) {
        return Err(VectorError::InvalidHeaderAlignment {
            header_len: header_len as u16,
        });
    }
    if header_len < metadata_end {
        return Err(VectorError::HeaderTooShort {
            header_len: header_len as u16,
            metadata_end,
        });
    }
    if header_len > bytes.len() {
        return Err(VectorError::HeaderBeyondInput {
            header_len: header_len as u16,
            actual: bytes.len(),
        });
    }

    let stored_crc = read_u32(bytes, HEADER_CRC_OFFSET);
    let computed_crc = crc32(&bytes[..HEADER_CRC_OFFSET]);
    if stored_crc != computed_crc {
        return Err(VectorError::HeaderCrcMismatch {
            stored: stored_crc,
            computed: computed_crc,
        });
    }

    let model_id_end = HEADER_FIXED_LEN + model_id_len;
    let model_id = std::str::from_utf8(&bytes[HEADER_FIXED_LEN..model_id_end])
        .map_err(|_| VectorError::InvalidUtf8 { field: "model_id" })?;
    let model_version = std::str::from_utf8(&bytes[model_id_end..metadata_end]).map_err(|_| {
        VectorError::InvalidUtf8 {
            field: "model_version",
        }
    })?;
    for (index, &byte) in bytes[metadata_end..header_len].iter().enumerate() {
        if byte != 0 {
            return Err(VectorError::NonZeroPadding {
                offset: metadata_end + index,
            });
        }
    }

    let expected_total_len = header_len
        .checked_add(payload_len as usize)
        .ok_or(VectorError::AllocationFailed { bytes: usize::MAX })?;
    if bytes.len() != expected_total_len {
        return Err(VectorError::EncodedLengthMismatch {
            expected: expected_total_len,
            actual: bytes.len(),
        });
    }

    Ok(VectorView {
        meta: VectorMeta {
            dim,
            dtype: VectorDtype::F32,
            normalized: flags & FLAG_NORMALIZED != 0,
            metric,
            model_id: model_id.to_owned(),
            model_version: model_version.to_owned(),
        },
        payload: &bytes[header_len..],
    })
}

fn read_u16(bytes: &[u8], offset: usize) -> u16 {
    let mut value = [0u8; 2];
    value.copy_from_slice(&bytes[offset..offset + 2]);
    u16::from_le_bytes(value)
}

fn read_u32(bytes: &[u8], offset: usize) -> u32 {
    let mut value = [0u8; 4];
    value.copy_from_slice(&bytes[offset..offset + 4]);
    u32::from_le_bytes(value)
}

/// Stable vector identifier. Reuse requires a newer generation.
pub type VectorId = u64;
/// Packed extent identifier.
pub type ExtentId = u64;
/// Packed chunk identifier (v1 uses one chunk per extent).
pub type ChunkId = u64;

/// B+Tree directory value for a canonical vector.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct VectorRef {
    pub vector_id: VectorId,
    pub generation: u64,
}

/// Schema partition key for a canonical vector arena.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ArenaKey {
    pub scope: String,
    pub layout_id: u16,
    pub dim: u32,
    pub dtype: u8,
}

/// Fixed-width canonical vector location (48 bytes, little-endian on disk).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ArenaLocation {
    pub arena_id: u64,
    pub extent_id: ExtentId,
    pub offset: u64,
    pub slot: u32,
    pub len: u32,
    pub generation: u64,
    pub reserved: u32,
    pub crc32: u32,
}
