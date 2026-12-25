//! Row layout descriptors for dense and block-quantized rows.

use crate::error::PleError;

/// Element type for dense rows.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Scalar {
    F16,
    BF16,
    F32,
    F8E4M3,
    I8,
}

impl Scalar {
    pub const fn code(self) -> u16 {
        match self {
            Self::F16 => 1,
            Self::BF16 => 2,
            Self::F32 => 3,
            Self::F8E4M3 => 4,
            Self::I8 => 5,
        }
    }

    pub const fn from_code(code: u16) -> Option<Self> {
        match code {
            1 => Some(Self::F16),
            2 => Some(Self::BF16),
            3 => Some(Self::F32),
            4 => Some(Self::F8E4M3),
            5 => Some(Self::I8),
            _ => None,
        }
    }

    pub const fn elem_bytes(self) -> u32 {
        match self {
            Self::F16 | Self::BF16 => 2,
            Self::F32 => 4,
            Self::F8E4M3 | Self::I8 => 1,
        }
    }
}

/// ggml quantization type codes supported as opaque fixed-size blocks.
#[allow(non_camel_case_types)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u16)]
pub enum QuantId {
    Q4_0 = 2,
    Q4_1 = 3,
    Q5_0 = 6,
    Q5_1 = 7,
    Q8_0 = 8,
    Q8_1 = 9,
    Q2K = 10,
    Q3K = 11,
    Q4K = 12,
    Q5K = 13,
    Q6K = 14,
    Q8K = 15,
    Iq2Xxs = 16,
    Iq2Xs = 17,
    Iq3Xxs = 18,
    Iq1S = 19,
    Iq4Nl = 20,
    Iq3S = 21,
    Iq2S = 22,
    Iq4Xs = 23,
    Iq1M = 29,
    Tq1_0 = 34,
    Tq2_0 = 35,
}

impl QuantId {
    pub const fn code(self) -> u16 {
        self as u16
    }

    pub const fn from_code(code: u16) -> Option<Self> {
        match code {
            2 => Some(Self::Q4_0),
            3 => Some(Self::Q4_1),
            6 => Some(Self::Q5_0),
            7 => Some(Self::Q5_1),
            8 => Some(Self::Q8_0),
            9 => Some(Self::Q8_1),
            10 => Some(Self::Q2K),
            11 => Some(Self::Q3K),
            12 => Some(Self::Q4K),
            13 => Some(Self::Q5K),
            14 => Some(Self::Q6K),
            15 => Some(Self::Q8K),
            16 => Some(Self::Iq2Xxs),
            17 => Some(Self::Iq2Xs),
            18 => Some(Self::Iq3Xxs),
            19 => Some(Self::Iq1S),
            20 => Some(Self::Iq4Nl),
            21 => Some(Self::Iq3S),
            22 => Some(Self::Iq2S),
            23 => Some(Self::Iq4Xs),
            29 => Some(Self::Iq1M),
            34 => Some(Self::Tq1_0),
            35 => Some(Self::Tq2_0),
            _ => None,
        }
    }

    /// `(block_elems, block_bytes)` for this ggml type.
    pub const fn block_geometry(self) -> (u16, u16) {
        match self {
            Self::Q4_0 | Self::Iq4Nl => (32, 18),
            Self::Q4_1 => (32, 20),
            Self::Q5_0 => (32, 22),
            Self::Q5_1 => (32, 24),
            Self::Q8_0 => (32, 34),
            Self::Q8_1 => (32, 36),
            Self::Q2K => (256, 84),
            Self::Q3K => (256, 110),
            Self::Q4K => (256, 144),
            Self::Q5K => (256, 176),
            Self::Q6K => (256, 210),
            Self::Q8K => (256, 292),
            Self::Iq2Xxs => (256, 66),
            Self::Iq2Xs => (256, 74),
            Self::Iq3Xxs => (256, 98),
            Self::Iq1S => (256, 50),
            Self::Iq3S => (256, 110),
            Self::Iq2S => (256, 82),
            Self::Iq4Xs => (256, 136),
            Self::Iq1M => (256, 56),
            Self::Tq1_0 => (256, 54),
            Self::Tq2_0 => (256, 66),
        }
    }
}

/// Physical layout of one layer row within a token.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RowLayout {
    Dense { scalar: Scalar, dim: u32 },
    Blocked { quant: QuantId, dim: u32 },
}

impl RowLayout {
    pub const fn dense(scalar: Scalar, dim: u32) -> Self {
        Self::Dense { scalar, dim }
    }

    pub const fn blocked(quant: QuantId, dim: u32) -> Self {
        Self::Blocked { quant, dim }
    }

    pub const fn dim(self) -> u32 {
        match self {
            Self::Dense { dim, .. } | Self::Blocked { dim, .. } => dim,
        }
    }

    pub const fn kind_code(self) -> u8 {
        match self {
            Self::Dense { .. } => 0,
            Self::Blocked { .. } => 1,
        }
    }

    pub const fn scalar_or_quant(self) -> u16 {
        match self {
            Self::Dense { scalar, .. } => scalar.code(),
            Self::Blocked { quant, .. } => quant.code(),
        }
    }

    pub const fn block_geometry(self) -> Option<(u16, u16)> {
        match self {
            Self::Dense { .. } => None,
            Self::Blocked { quant, .. } => Some(quant.block_geometry()),
        }
    }

    /// Exact bytes of one layer row (no padding).
    pub fn layer_bytes(self) -> Result<u32, PleError> {
        let dim = self.dim();
        if dim == 0 {
            return Err(PleError::InvalidLayout("dim must be > 0".into()));
        }
        match self {
            Self::Dense { scalar, .. } => dim
                .checked_mul(scalar.elem_bytes())
                .ok_or_else(|| PleError::InvalidLayout("layer_bytes overflow".into())),
            Self::Blocked { quant, .. } => {
                let (block_elems, block_bytes) = quant.block_geometry();
                let be = u32::from(block_elems);
                if !dim.is_multiple_of(be) {
                    return Err(PleError::InvalidLayout(format!(
                        "dim {dim} is not divisible by block_elems {block_elems}"
                    )));
                }
                let blocks = u64::from(dim / be);
                blocks
                    .checked_mul(u64::from(block_bytes))
                    .and_then(|v| u32::try_from(v).ok())
                    .ok_or_else(|| PleError::InvalidLayout("layer_bytes overflow".into()))
            }
        }
    }
}
