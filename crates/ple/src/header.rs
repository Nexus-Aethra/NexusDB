//! Fixed 128-byte header codec and validation for `.ple` files.

use crate::crc::crc32c;
use crate::error::PleError;
use crate::layout::{QuantId, RowLayout, Scalar};

/// File magic.
pub const MAGIC: [u8; 4] = *b"PLE1";
/// Format version.
pub const VERSION: u16 = 1;
/// Fixed header size in bytes.
pub const HEADER_SIZE: usize = 128;
/// Data region offset (page aligned).
pub const DATA_OFFSET: usize = 4096;
/// Token stride alignment in bytes.
pub const ALIGN: u32 = 64;

fn align_up_u32(value: u32, align: u32) -> Option<u32> {
    let rem = value % align;
    if rem == 0 {
        Some(value)
    } else {
        value.checked_add(align - rem)
    }
}

fn u16_at(buf: &[u8], off: usize) -> u16 {
    u16::from_le_bytes([buf[off], buf[off + 1]])
}

fn u32_at(buf: &[u8], off: usize) -> u32 {
    u32::from_le_bytes(buf[off..off + 4].try_into().unwrap())
}

fn u64_at(buf: &[u8], off: usize) -> u64 {
    u64::from_le_bytes(buf[off..off + 8].try_into().unwrap())
}

/// Decoded `.ple` header.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PleHeader {
    pub layout: RowLayout,
    pub layers: u16,
    pub rows: u32,
    pub vocab: u32,
    pub generation: u64,
    pub data_crc32c: u32,
    pub layer_bytes: u32,
    pub stride: u32,
}

impl PleHeader {
    pub fn new(layout: RowLayout, layers: u16, rows: u32) -> Result<Self, PleError> {
        if layers == 0 {
            return Err(PleError::InvalidLayout("layers must be > 0".into()));
        }
        if rows == 0 {
            return Err(PleError::InvalidLayout("rows must be > 0".into()));
        }
        let layer_bytes = layout.layer_bytes()?;
        let payload = (layers as u64)
            .checked_mul(u64::from(layer_bytes))
            .ok_or_else(|| PleError::InvalidLayout("payload size overflow".into()))?;
        let payload_u32 = u32::try_from(payload)
            .map_err(|_| PleError::InvalidLayout("payload size overflow".into()))?;
        let stride = align_up_u32(payload_u32, ALIGN)
            .ok_or_else(|| PleError::InvalidLayout("stride overflow".into()))?;
        Ok(Self {
            layout,
            layers,
            rows,
            vocab: rows,
            generation: 0,
            data_crc32c: 0,
            layer_bytes,
            stride,
        })
    }

    pub fn with_vocab(mut self, vocab: u32) -> Self {
        self.vocab = vocab;
        self
    }

    pub fn with_generation(mut self, generation: u64) -> Self {
        self.generation = generation;
        self
    }

    pub fn dim(&self) -> u32 {
        self.layout.dim()
    }

    pub fn payload_len(&self) -> u32 {
        u32::from(self.layers).saturating_mul(self.layer_bytes)
    }

    pub fn padding_len(&self) -> u32 {
        self.stride.saturating_sub(self.payload_len())
    }

    pub fn expected_file_len(&self) -> Result<u64, PleError> {
        let data = u64::from(self.rows)
            .checked_mul(u64::from(self.stride))
            .ok_or_else(|| PleError::InvalidLayout("data size overflow".into()))?;
        (DATA_OFFSET as u64)
            .checked_add(data)
            .ok_or_else(|| PleError::InvalidLayout("file size overflow".into()))
    }

    pub fn validate(&self) -> Result<(), PleError> {
        if self.layers == 0 || self.rows == 0 {
            return Err(PleError::InvalidLayout(
                "layers and rows must be > 0".into(),
            ));
        }
        let expected_layer_bytes = self.layout.layer_bytes()?;
        if self.layer_bytes != expected_layer_bytes {
            return Err(PleError::InvalidLayout(format!(
                "layer_bytes mismatch: header {}, layout {expected_layer_bytes}",
                self.layer_bytes
            )));
        }
        let payload = u32::from(self.layers)
            .checked_mul(self.layer_bytes)
            .ok_or_else(|| PleError::InvalidLayout("payload size overflow".into()))?;
        let expected_stride = align_up_u32(payload, ALIGN)
            .ok_or_else(|| PleError::InvalidLayout("stride overflow".into()))?;
        if self.stride != expected_stride {
            return Err(PleError::InvalidLayout(format!(
                "stride mismatch: header {}, expected {expected_stride}",
                self.stride
            )));
        }
        self.expected_file_len()?;
        Ok(())
    }

    pub fn encode(&self) -> [u8; HEADER_SIZE] {
        debug_assert!(
            self.validate().is_ok(),
            "encoding an invalid PleHeader: {:?}",
            self.validate()
        );
        let mut buf = [0u8; HEADER_SIZE];
        buf[0..4].copy_from_slice(&MAGIC);
        buf[4..6].copy_from_slice(&VERSION.to_le_bytes());
        buf[6] = self.layout.kind_code();
        buf[8..10].copy_from_slice(&self.layout.scalar_or_quant().to_le_bytes());
        let (block_elems, block_bytes) = self.layout.block_geometry().unwrap_or((0, 0));
        buf[10..12].copy_from_slice(&block_elems.to_le_bytes());
        buf[12..14].copy_from_slice(&block_bytes.to_le_bytes());
        buf[14..16].copy_from_slice(&self.layers.to_le_bytes());
        buf[16..20].copy_from_slice(&self.dim().to_le_bytes());
        buf[20..24].copy_from_slice(&self.rows.to_le_bytes());
        buf[24..28].copy_from_slice(&self.layer_bytes.to_le_bytes());
        buf[28..32].copy_from_slice(&self.stride.to_le_bytes());
        buf[32..36].copy_from_slice(&(DATA_OFFSET as u32).to_le_bytes());
        buf[36..40].copy_from_slice(&self.vocab.to_le_bytes());
        buf[40..48].copy_from_slice(&self.generation.to_le_bytes());
        buf[48..52].copy_from_slice(&self.data_crc32c.to_le_bytes());
        let crc = crc32c(&buf[..124]);
        buf[124..128].copy_from_slice(&crc.to_le_bytes());
        buf
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, PleError> {
        if bytes.len() < HEADER_SIZE {
            return Err(PleError::CorruptHeader(format!(
                "header too short: {} < {HEADER_SIZE}",
                bytes.len()
            )));
        }
        let raw = &bytes[..HEADER_SIZE];
        let magic: [u8; 4] = raw[0..4].try_into().unwrap();
        if magic != MAGIC {
            return Err(PleError::BadMagic(magic));
        }
        let version = u16_at(raw, 4);
        if version != VERSION {
            return Err(PleError::UnsupportedVersion(version));
        }
        let stored_crc = u32_at(raw, 124);
        let actual_crc = crc32c(&raw[..124]);
        if stored_crc != actual_crc {
            return Err(PleError::CorruptHeader(format!(
                "header crc mismatch: stored {stored_crc:#010x}, actual {actual_crc:#010x}"
            )));
        }
        let kind = raw[6];
        let scalar_or_quant = u16_at(raw, 8);
        let block_elems = u16_at(raw, 10);
        let block_bytes = u16_at(raw, 12);
        let layers = u16_at(raw, 14);
        let dim = u32_at(raw, 16);
        let rows = u32_at(raw, 20);
        let layer_bytes = u32_at(raw, 24);
        let stride = u32_at(raw, 28);
        let data_offset = u32_at(raw, 32);
        let vocab = u32_at(raw, 36);
        let generation = u64_at(raw, 40);
        let data_crc32c = u32_at(raw, 48);
        if data_offset as usize != DATA_OFFSET {
            return Err(PleError::CorruptHeader(format!(
                "unexpected data_offset {data_offset}"
            )));
        }
        let layout = match kind {
            0 => {
                let scalar = Scalar::from_code(scalar_or_quant).ok_or_else(|| {
                    PleError::InvalidLayout(format!("unknown scalar code {scalar_or_quant}"))
                })?;
                if block_elems != 0 || block_bytes != 0 {
                    return Err(PleError::CorruptHeader(
                        "dense layout must have zero block geometry".into(),
                    ));
                }
                RowLayout::Dense { scalar, dim }
            }
            1 => {
                let quant = QuantId::from_code(scalar_or_quant)
                    .ok_or(PleError::UnsupportedQuant(scalar_or_quant))?;
                let (expected_elems, expected_bytes) = quant.block_geometry();
                if block_elems != expected_elems || block_bytes != expected_bytes {
                    return Err(PleError::CorruptHeader(format!(
                        "block geometry mismatch: header ({block_elems},{block_bytes}), expected ({expected_elems},{expected_bytes})"
                    )));
                }
                RowLayout::Blocked { quant, dim }
            }
            other => {
                return Err(PleError::InvalidLayout(format!(
                    "unknown layout kind {other}"
                )));
            }
        };
        let header = Self {
            layout,
            layers,
            rows,
            vocab,
            generation,
            data_crc32c,
            layer_bytes,
            stride,
        };
        header.validate()?;
        Ok(header)
    }
}
