//! Safetensors reader: header JSON plus byte ranges; values are never decoded.

use std::fs::File;
use std::io::Read;
use std::path::Path;

use crate::error::PleError;
use crate::layout::Scalar;

use super::{SourceFile, SourceFormat, TensorDtype, TensorInfo, derive_layout};

const MAX_HEADER_LEN: u64 = 1 << 30;

pub fn parse(path: &Path) -> Result<SourceFile, PleError> {
    let mut file = File::open(path)?;
    let file_len = file.metadata()?.len();
    if file_len < 8 {
        return Err(PleError::Import(format!(
            "safetensors file too short: {file_len} bytes"
        )));
    }
    let mut len_buf = [0u8; 8];
    file.read_exact(&mut len_buf)?;
    let header_len = u64::from_le_bytes(len_buf);
    if header_len == 0 || header_len > MAX_HEADER_LEN {
        return Err(PleError::Import(format!(
            "invalid safetensors header length {header_len}"
        )));
    }
    let header_end = 8u64
        .checked_add(header_len)
        .ok_or_else(|| PleError::Import("safetensors header length overflow".into()))?;
    if header_end > file_len {
        return Err(PleError::Import(format!(
            "safetensors header length {header_len} exceeds file size {file_len}"
        )));
    }
    let header_len_usize = usize::try_from(header_len)
        .map_err(|_| PleError::Import("safetensors header too large".into()))?;
    let mut header_buf = vec![0u8; header_len_usize];
    file.read_exact(&mut header_buf)?;
    let value: serde_json::Value = serde_json::from_slice(&header_buf)
        .map_err(|e| PleError::Import(format!("invalid safetensors header JSON: {e}")))?;
    let object = value
        .as_object()
        .ok_or_else(|| PleError::Import("safetensors header is not a JSON object".into()))?;

    let mut metadata = Vec::new();
    let mut tensors = Vec::new();
    for (name, value) in object {
        if name == "__metadata__" {
            if let Some(map) = value.as_object() {
                for (k, v) in map {
                    metadata.push((k.clone(), v.as_str().unwrap_or("").to_string()));
                }
            }
            continue;
        }
        let tensor = value.as_object().ok_or_else(|| {
            PleError::Import(format!("tensor {name} descriptor is not an object"))
        })?;
        let dtype_str = tensor
            .get("dtype")
            .and_then(|v| v.as_str())
            .ok_or_else(|| PleError::Import(format!("tensor {name} missing dtype")))?;
        let shape = tensor
            .get("shape")
            .and_then(|v| v.as_array())
            .ok_or_else(|| PleError::Import(format!("tensor {name} missing shape")))?;
        let offsets = tensor
            .get("data_offsets")
            .and_then(|v| v.as_array())
            .ok_or_else(|| PleError::Import(format!("tensor {name} missing data_offsets")))?;
        if offsets.len() != 2 {
            return Err(PleError::Import(format!(
                "tensor {name} data_offsets must have two entries"
            )));
        }
        let begin = offsets[0]
            .as_u64()
            .ok_or_else(|| PleError::Import(format!("tensor {name} invalid data_offsets[0]")))?;
        let end = offsets[1]
            .as_u64()
            .ok_or_else(|| PleError::Import(format!("tensor {name} invalid data_offsets[1]")))?;
        if end < begin {
            return Err(PleError::Import(format!(
                "tensor {name} data_offsets reversed"
            )));
        }
        let data_offset = header_end
            .checked_add(begin)
            .ok_or_else(|| PleError::Import(format!("tensor {name} offset overflow")))?;
        let data_end = header_end
            .checked_add(end)
            .ok_or_else(|| PleError::Import(format!("tensor {name} offset overflow")))?;
        if data_end > file_len {
            return Err(PleError::Import(format!(
                "tensor {name} data range [{begin}, {end}) exceeds file size {file_len}"
            )));
        }
        let dims = shape
            .iter()
            .map(|v| {
                v.as_u64().ok_or_else(|| {
                    PleError::Import(format!("tensor {name} shape contains non-u64"))
                })
            })
            .collect::<Result<Vec<u64>, PleError>>()?;
        let dtype = map_dtype(dtype_str);
        let byte_len = end - begin;
        let derived = if dims.len() == 2 {
            derive_layout(dims[0], dims[1], &dtype)
        } else {
            None
        };
        if let Some((_, rows, _, layer_bytes, expected_len)) = derived
            && byte_len != expected_len
        {
            return Err(PleError::Import(format!(
                "tensor {name}: data length {byte_len} != rows {rows} * layer_bytes {layer_bytes} ({expected_len})"
            )));
        }
        let (layout, rows, dim, layer_bytes) = match derived {
            Some((layout, rows, dim, layer_bytes, _)) => {
                (Some(layout), Some(rows), Some(dim), Some(layer_bytes))
            }
            None => (None, None, None, None),
        };
        tensors.push(TensorInfo {
            name: name.clone(),
            dims,
            dtype,
            layout,
            rows,
            dim,
            layer_bytes,
            byte_len: Some(byte_len),
            data_offset,
        });
    }
    Ok(SourceFile {
        format: SourceFormat::Safetensors,
        tensors,
        metadata,
        data_section_offset: header_end,
    })
}

fn map_dtype(name: &str) -> TensorDtype {
    match name {
        "F16" => TensorDtype::Dense(Scalar::F16),
        "BF16" => TensorDtype::Dense(Scalar::BF16),
        "F32" => TensorDtype::Dense(Scalar::F32),
        "F8_E4M3" => TensorDtype::Dense(Scalar::F8E4M3),
        "I8" => TensorDtype::Dense(Scalar::I8),
        other => TensorDtype::Other(other.to_string()),
    }
}
