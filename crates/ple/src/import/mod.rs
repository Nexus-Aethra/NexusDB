//! Import adapters for safetensors and GGUF model files.

pub mod gguf;
mod pack;
pub mod safetensors;

pub use pack::{PackSpec, PackSummary, TensorPackSpec, pack, pack_tensor};

use std::fs::File;
use std::io::Read;
use std::path::Path;

use crate::error::PleError;
use crate::layout::{QuantId, RowLayout, Scalar};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SourceFormat {
    Safetensors,
    Gguf,
}

impl SourceFormat {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Safetensors => "safetensors",
            Self::Gguf => "gguf",
        }
    }
}

#[derive(Clone, Debug)]
pub enum TensorDtype {
    Dense(Scalar),
    Blocked(QuantId),
    Other(String),
}

impl TensorDtype {
    pub fn label(&self) -> String {
        match self {
            Self::Dense(scalar) => format!("{scalar:?}"),
            Self::Blocked(quant) => format!("{quant:?}"),
            Self::Other(label) => label.clone(),
        }
    }
}

/// Metadata for one tensor in the source file.
#[derive(Clone, Debug)]
pub struct TensorInfo {
    pub name: String,
    /// Native tensor dimensions: safetensors `[rows, dim]`, GGUF `[dim, rows]`.
    pub dims: Vec<u64>,
    pub dtype: TensorDtype,
    /// Set only for supported 2-D PLE tensors.
    pub layout: Option<RowLayout>,
    pub rows: Option<u32>,
    pub dim: Option<u32>,
    pub layer_bytes: Option<u32>,
    pub byte_len: Option<u64>,
    /// Absolute file offset of the first tensor byte.
    pub data_offset: u64,
}

#[derive(Clone, Debug)]
pub struct SourceFile {
    pub format: SourceFormat,
    pub tensors: Vec<TensorInfo>,
    pub metadata: Vec<(String, String)>,
    pub data_section_offset: u64,
}

impl SourceFile {
    pub fn find(&self, name: &str) -> Option<&TensorInfo> {
        self.tensors.iter().find(|t| t.name == name)
    }
}

/// Detect a supported source format from the first bytes of a file.
pub fn detect_format(head: &[u8], file_len: u64) -> Option<SourceFormat> {
    if head.len() >= 4 && &head[..4] == b"GGUF" {
        return Some(SourceFormat::Gguf);
    }
    if head.len() >= 9 && head[8] == b'{' {
        let header_len = u64::from_le_bytes(head[..8].try_into().unwrap());
        if header_len > 0
            && 8u64
                .checked_add(header_len)
                .is_some_and(|end| end <= file_len)
        {
            return Some(SourceFormat::Safetensors);
        }
    }
    None
}

pub fn parse_source(path: &Path) -> Result<SourceFile, PleError> {
    let mut file = File::open(path)?;
    let file_len = file.metadata()?.len();
    let mut head = [0u8; 16];
    let filled = read_up_to(&mut file, &mut head)?;
    let format = detect_format(&head[..filled], file_len).ok_or_else(|| {
        PleError::Import(format!("unrecognized model format: {}", path.display()))
    })?;
    match format {
        SourceFormat::Safetensors => safetensors::parse(path),
        SourceFormat::Gguf => gguf::parse(path),
    }
}

fn read_up_to(file: &mut File, buf: &mut [u8]) -> Result<usize, PleError> {
    let mut filled = 0;
    while filled < buf.len() {
        let n = file.read(&mut buf[filled..])?;
        if n == 0 {
            break;
        }
        filled += n;
    }
    Ok(filled)
}

/// Derive a supported row layout from `(rows, dim)` and a dtype.
///
/// Returns `None` when the tensor is not a supported 2-D PLE tensor.
pub(crate) fn derive_layout(
    rows64: u64,
    dim64: u64,
    dtype: &TensorDtype,
) -> Option<(RowLayout, u32, u32, u32, u64)> {
    if rows64 == 0 || dim64 == 0 {
        return None;
    }
    let rows = u32::try_from(rows64).ok()?;
    let dim = u32::try_from(dim64).ok()?;
    let layout = match dtype {
        TensorDtype::Dense(scalar) => RowLayout::Dense {
            scalar: *scalar,
            dim,
        },
        TensorDtype::Blocked(quant) => RowLayout::Blocked { quant: *quant, dim },
        TensorDtype::Other(_) => return None,
    };
    let layer_bytes = layout.layer_bytes().ok()?;
    let byte_len = u64::from(rows).checked_mul(u64::from(layer_bytes))?;
    Some((layout, rows, dim, layer_bytes, byte_len))
}
