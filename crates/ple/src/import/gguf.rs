//! GGUF reader: header, metadata KV skipping and tensor infos; payload blocks
//! stay opaque and are never decoded.

use std::fs::File;
use std::io::{BufReader, Read, Seek, SeekFrom};
use std::path::Path;

use crate::error::PleError;
use crate::layout::{QuantId, Scalar};

use super::{SourceFile, SourceFormat, TensorDtype, TensorInfo, derive_layout};

const GGUF_MAGIC: [u8; 4] = *b"GGUF";
const MAX_STRING_LEN: u64 = 1 << 30;
const MAX_COUNT: u64 = 1 << 24;

struct Reader {
    file: BufReader<File>,
    len: u64,
    pos: u64,
}

impl Reader {
    fn new(path: &Path) -> Result<Self, PleError> {
        let file = File::open(path)?;
        let len = file.metadata()?.len();
        Ok(Self {
            file: BufReader::new(file),
            len,
            pos: 0,
        })
    }

    fn remaining(&self) -> u64 {
        self.len.saturating_sub(self.pos)
    }

    fn read_exact(&mut self, buf: &mut [u8]) -> Result<(), PleError> {
        let end = self
            .pos
            .checked_add(buf.len() as u64)
            .ok_or_else(|| PleError::Import("gguf position overflow".into()))?;
        if end > self.len {
            return Err(PleError::Import(format!(
                "truncated GGUF file at offset {}",
                self.pos
            )));
        }
        self.file.read_exact(buf)?;
        self.pos = end;
        Ok(())
    }

    fn skip(&mut self, n: u64) -> Result<(), PleError> {
        let end = self
            .pos
            .checked_add(n)
            .ok_or_else(|| PleError::Import("gguf skip overflow".into()))?;
        if end > self.len {
            return Err(PleError::Import(format!(
                "truncated GGUF file at offset {}",
                self.pos
            )));
        }
        let delta = i64::try_from(n).map_err(|_| PleError::Import("gguf skip too large".into()))?;
        self.file.seek(SeekFrom::Current(delta))?;
        self.pos = end;
        Ok(())
    }

    fn read_u8(&mut self) -> Result<u8, PleError> {
        let mut buf = [0u8; 1];
        self.read_exact(&mut buf)?;
        Ok(buf[0])
    }

    fn read_u16(&mut self) -> Result<u16, PleError> {
        let mut buf = [0u8; 2];
        self.read_exact(&mut buf)?;
        Ok(u16::from_le_bytes(buf))
    }

    fn read_u32(&mut self) -> Result<u32, PleError> {
        let mut buf = [0u8; 4];
        self.read_exact(&mut buf)?;
        Ok(u32::from_le_bytes(buf))
    }

    fn read_u64(&mut self) -> Result<u64, PleError> {
        let mut buf = [0u8; 8];
        self.read_exact(&mut buf)?;
        Ok(u64::from_le_bytes(buf))
    }

    fn read_string_limited(&mut self, max: u64) -> Result<String, PleError> {
        let len = self.read_u64()?;
        if len > max || len > MAX_STRING_LEN {
            return Err(PleError::Import(format!(
                "GGUF string length {len} exceeds limit"
            )));
        }
        if len > self.remaining() {
            return Err(PleError::Import("truncated GGUF string".into()));
        }
        let len = usize::try_from(len).map_err(|_| PleError::Import("string too long".into()))?;
        let mut buf = vec![0u8; len];
        self.read_exact(&mut buf)?;
        String::from_utf8(buf)
            .map_err(|_| PleError::Import("GGUF string is not valid UTF-8".into()))
    }

    fn skip_string(&mut self) -> Result<(), PleError> {
        let len = self.read_u64()?;
        self.skip(len)
    }

    fn align_to(&mut self, alignment: u64) -> Result<(), PleError> {
        let rem = self.pos % alignment;
        if rem != 0 {
            self.skip(alignment - rem)?;
        }
        Ok(())
    }
}

pub fn parse(path: &Path) -> Result<SourceFile, PleError> {
    let mut r = Reader::new(path)?;
    let mut magic = [0u8; 4];
    r.read_exact(&mut magic)?;
    if magic != GGUF_MAGIC {
        return Err(PleError::Import(format!("bad GGUF magic: {magic:?}")));
    }
    let version = r.read_u32()?;
    if version != 2 && version != 3 {
        return Err(PleError::Import(format!(
            "unsupported GGUF version {version}"
        )));
    }
    let tensor_count = r.read_u64()?;
    let kv_count = r.read_u64()?;
    if tensor_count > MAX_COUNT || kv_count > MAX_COUNT {
        return Err(PleError::Import(format!(
            "unreasonable GGUF counts: tensors={tensor_count}, metadata={kv_count}"
        )));
    }

    let mut alignment = 32u64;
    let mut metadata = Vec::new();
    for _ in 0..kv_count {
        let key = r.read_string_limited(1 << 20)?;
        let value_type = r.read_u32()?;
        let summary = read_metadata_value(&mut r, value_type, 0)?;
        if key == "general.alignment" {
            alignment = summary.parse::<u64>().map_err(|_| {
                PleError::Import(format!("invalid general.alignment value {summary:?}"))
            })?;
        }
        metadata.push((key, summary));
    }
    if alignment == 0 || alignment > (1 << 20) {
        return Err(PleError::Import(format!(
            "invalid GGUF alignment {alignment}"
        )));
    }

    let mut raw = Vec::with_capacity(tensor_count as usize);
    for _ in 0..tensor_count {
        let name = r.read_string_limited(1 << 20)?;
        let n_dims = r.read_u32()?;
        if n_dims == 0 || n_dims > 8 {
            return Err(PleError::Import(format!(
                "tensor {name} has unsupported n_dims {n_dims}"
            )));
        }
        let mut dims = Vec::with_capacity(n_dims as usize);
        for _ in 0..n_dims {
            dims.push(r.read_u64()?);
        }
        let type_code = r.read_u32()?;
        let offset = r.read_u64()?;
        raw.push((name, dims, type_code, offset));
    }
    r.align_to(alignment)?;
    let data_section_offset = r.pos;
    let file_len = r.len;

    let mut tensors = Vec::with_capacity(raw.len());
    for (name, dims, type_code, offset) in raw {
        let dtype = map_ggml_type(type_code);
        let derived = if dims.len() == 2 {
            derive_layout(dims[1], dims[0], &dtype)
        } else {
            None
        };
        let byte_len = derived.as_ref().map(|(_, _, _, _, len)| *len);
        let data_offset = data_section_offset
            .checked_add(offset)
            .ok_or_else(|| PleError::Import(format!("tensor {name} offset overflow")))?;
        if let Some(len) = byte_len {
            let end = data_offset
                .checked_add(len)
                .ok_or_else(|| PleError::Import(format!("tensor {name} end overflow")))?;
            if end > file_len {
                return Err(PleError::Import(format!(
                    "tensor {name} data range exceeds file size {file_len}"
                )));
            }
        } else if data_offset > file_len {
            return Err(PleError::Import(format!(
                "tensor {name} offset beyond file size"
            )));
        }
        let (layout, rows, dim, layer_bytes) = match derived {
            Some((layout, rows, dim, layer_bytes, _)) => {
                (Some(layout), Some(rows), Some(dim), Some(layer_bytes))
            }
            None => (None, None, None, None),
        };
        tensors.push(TensorInfo {
            name,
            dims,
            dtype,
            layout,
            rows,
            dim,
            layer_bytes,
            byte_len,
            data_offset,
        });
    }
    Ok(SourceFile {
        format: SourceFormat::Gguf,
        tensors,
        metadata,
        data_section_offset,
    })
}

fn map_ggml_type(code: u32) -> TensorDtype {
    match code {
        0 => TensorDtype::Dense(Scalar::F32),
        1 => TensorDtype::Dense(Scalar::F16),
        24 => TensorDtype::Dense(Scalar::I8),
        30 => TensorDtype::Dense(Scalar::BF16),
        other => match u16::try_from(other).ok().and_then(QuantId::from_code) {
            Some(quant) => TensorDtype::Blocked(quant),
            None => TensorDtype::Other(format!("ggml_type({other})")),
        },
    }
}

fn read_metadata_value(r: &mut Reader, value_type: u32, depth: u32) -> Result<String, PleError> {
    if depth > 8 {
        return Err(PleError::Import("GGUF metadata nesting too deep".into()));
    }
    match value_type {
        0 => Ok(r.read_u8()?.to_string()),
        1 => Ok((r.read_u8()? as i8).to_string()),
        2 => Ok(r.read_u16()?.to_string()),
        3 => Ok((r.read_u16()? as i16).to_string()),
        4 => Ok(r.read_u32()?.to_string()),
        5 => Ok((r.read_u32()? as i32).to_string()),
        6 => Ok(format!("{}", f32::from_bits(r.read_u32()?))),
        7 => Ok((r.read_u8()? != 0).to_string()),
        8 => {
            let len = r.read_u64()?;
            if len > 4096 {
                r.skip(len)?;
                Ok(format!("<string len={len}>"))
            } else {
                if len > r.remaining() {
                    return Err(PleError::Import("truncated GGUF string".into()));
                }
                let len =
                    usize::try_from(len).map_err(|_| PleError::Import("string too long".into()))?;
                let mut buf = vec![0u8; len];
                r.read_exact(&mut buf)?;
                Ok(String::from_utf8_lossy(&buf).into_owned())
            }
        }
        9 => {
            let elem_type = r.read_u32()?;
            let count = r.read_u64()?;
            skip_array(r, elem_type, count, depth + 1)?;
            Ok(format!("<array type={elem_type} len={count}>"))
        }
        10 => Ok(r.read_u64()?.to_string()),
        11 => Ok((r.read_u64()? as i64).to_string()),
        12 => Ok(format!("{}", f64::from_bits(r.read_u64()?))),
        other => Err(PleError::Import(format!(
            "unknown GGUF metadata value type {other}"
        ))),
    }
}

fn skip_array(r: &mut Reader, elem_type: u32, count: u64, depth: u32) -> Result<(), PleError> {
    if depth > 8 {
        return Err(PleError::Import("GGUF array nesting too deep".into()));
    }
    let elem_size = match elem_type {
        0 | 1 | 7 => Some(1u64),
        2..=3 => Some(2),
        4..=6 => Some(4),
        10..=12 => Some(8),
        8 | 9 => None,
        other => {
            return Err(PleError::Import(format!(
                "unknown GGUF array element type {other}"
            )));
        }
    };
    if let Some(size) = elem_size {
        let bytes = count
            .checked_mul(size)
            .ok_or_else(|| PleError::Import("GGUF array size overflow".into()))?;
        r.skip(bytes)?;
        return Ok(());
    }
    if elem_type == 8 {
        if count > r.remaining() / 8 {
            return Err(PleError::Import("truncated GGUF string array".into()));
        }
        for _ in 0..count {
            r.skip_string()?;
        }
        return Ok(());
    }
    if count > r.remaining() / 12 {
        return Err(PleError::Import("truncated GGUF nested array".into()));
    }
    for _ in 0..count {
        let inner_type = r.read_u32()?;
        let inner_count = r.read_u64()?;
        skip_array(r, inner_type, inner_count, depth + 1)?;
    }
    Ok(())
}
