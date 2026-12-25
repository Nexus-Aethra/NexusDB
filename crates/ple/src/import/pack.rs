//! Token-major packing of selected layer tensors into a `.ple` image.

use std::fs::File;
use std::path::Path;

use crate::PleBuilder;
use crate::error::PleError;
use crate::header::PleHeader;
use crate::layout::RowLayout;

use super::{SourceFile, SourceFormat, TensorInfo, parse_source};

#[derive(Clone, Debug)]
pub struct PackSpec {
    pub pattern: String,
    pub layers: Option<u16>,
    pub dim: Option<u32>,
    pub rows: Option<u32>,
    pub vocab: Option<u32>,
}

/// Specification for packing one explicitly named tensor into a `.ple` image.
/// `layers` is optional and, when provided, must be `1` (the single tensor
/// becomes layer 0; e.g. Qwen4 `per_layer_token_embd.weight`).
#[derive(Clone, Debug, Default)]
pub struct TensorPackSpec {
    pub layers: Option<u16>,
    pub dim: Option<u32>,
    pub rows: Option<u32>,
    pub vocab: Option<u32>,
}

#[derive(Clone, Debug)]
pub struct PackSummary {
    pub header: PleHeader,
    pub source_format: SourceFormat,
    pub tensor_names: Vec<String>,
    pub file_len: u64,
}

struct SelectedTensor {
    info: TensorInfo,
    rows: u32,
    dim: u32,
    layer_bytes: u32,
    layout: RowLayout,
}

/// Pack the selected layer tensors of a model file into a token-major `.ple`
/// image. All layers must share one layout in format version 1.
pub fn pack(input: &Path, output: &Path, spec: &PackSpec) -> Result<PackSummary, PleError> {
    if !spec.pattern.contains("{layer}") {
        return Err(PleError::Import(
            "layer pattern must contain {layer}".into(),
        ));
    }
    let source = parse_source(input)?;
    let names = resolve_layer_names(&source, spec)?;
    pack_from_source(
        input,
        output,
        &source,
        names,
        spec.layers,
        spec.dim,
        spec.rows,
        spec.vocab,
    )
}

/// Pack one explicitly named tensor into a single-layer `.ple` v1 image.
///
/// This supports e.g. the Qwen4 PLE single tensor `per_layer_token_embd.weight`
/// without requiring a `blk.{layer}...` pattern. The v1 header always gets
/// `layers = 1`, so the tensor occupies layer 0 of each token row; existing
/// multi-layer `pack` behavior and the on-disk format are unchanged.
pub fn pack_tensor(
    input: &Path,
    output: &Path,
    tensor_name: &str,
    spec: &TensorPackSpec,
) -> Result<PackSummary, PleError> {
    if tensor_name.is_empty() {
        return Err(PleError::Import("tensor name must not be empty".into()));
    }
    if let Some(layers) = spec.layers
        && layers != 1
    {
        return Err(PleError::Import(format!(
            "single-tensor packing requires layers=1 (got {layers})"
        )));
    }
    let source = parse_source(input)?;
    if source.find(tensor_name).is_none() {
        return Err(PleError::Import(format!(
            "tensor {tensor_name} not found in {}",
            input.display()
        )));
    }
    pack_from_source(
        input,
        output,
        &source,
        vec![tensor_name.to_string()],
        Some(1),
        spec.dim,
        spec.rows,
        spec.vocab,
    )
}

#[allow(clippy::too_many_arguments)]
fn pack_from_source(
    input: &Path,
    output: &Path,
    source: &SourceFile,
    names: Vec<String>,
    layers_override: Option<u16>,
    dim_override: Option<u32>,
    rows_override: Option<u32>,
    vocab_override: Option<u32>,
) -> Result<PackSummary, PleError> {
    let mut selected = Vec::with_capacity(names.len());
    for (layer, name) in names.iter().enumerate() {
        let info = source
            .find(name)
            .cloned()
            .ok_or_else(|| PleError::Import(format!("layer {layer} tensor {name} not found")))?;
        let (layout, rows, dim, layer_bytes, byte_len) = match (
            info.layout,
            info.rows,
            info.dim,
            info.layer_bytes,
            info.byte_len,
        ) {
            (Some(layout), Some(rows), Some(dim), Some(layer_bytes), Some(byte_len)) => {
                (layout, rows, dim, layer_bytes, byte_len)
            }
            _ => {
                return Err(PleError::Import(format!(
                    "tensor {name} (layer {layer}) is not a supported 2-D PLE tensor: dims={:?} dtype={}",
                    info.dims,
                    info.dtype.label()
                )));
            }
        };
        let expected = u64::from(rows)
            .checked_mul(u64::from(layer_bytes))
            .ok_or_else(|| PleError::Import(format!("tensor {name} size overflow")))?;
        if byte_len != expected {
            return Err(PleError::Import(format!(
                "tensor {name}: byte length {byte_len} != rows {rows} * layer_bytes {layer_bytes} ({expected})"
            )));
        }
        selected.push(SelectedTensor {
            info,
            rows,
            dim,
            layer_bytes,
            layout,
        });
    }

    let first = &selected[0];
    for (layer, tensor) in selected.iter().enumerate().skip(1) {
        if tensor.layout != first.layout
            || tensor.rows != first.rows
            || tensor.dim != first.dim
            || tensor.layer_bytes != first.layer_bytes
        {
            return Err(PleError::Import(format!(
                "layer {layer} tensor {} layout mismatch: {:?} rows={} dim={} layer_bytes={} vs layer 0 {:?} rows={} dim={} layer_bytes={} (v1 requires one uniform layout for all layers)",
                tensor.info.name,
                tensor.layout,
                tensor.rows,
                tensor.dim,
                tensor.layer_bytes,
                first.layout,
                first.rows,
                first.dim,
                first.layer_bytes
            )));
        }
    }

    let rows = first.rows;
    let dim = first.dim;
    let layer_bytes = first.layer_bytes;
    let layout = first.layout;
    if let Some(expected_dim) = dim_override
        && expected_dim != dim
    {
        return Err(PleError::Import(format!(
            "configured dim {expected_dim} does not match tensor dim {dim}"
        )));
    }
    if let Some(expected_rows) = rows_override
        && expected_rows != rows
    {
        return Err(PleError::Import(format!(
            "configured rows {expected_rows} does not match tensor rows {rows}"
        )));
    }
    if let Some(expected_layers) = layers_override
        && usize::from(expected_layers) != selected.len()
    {
        return Err(PleError::Import(format!(
            "configured layers {expected_layers} does not match matched tensor count {}",
            selected.len()
        )));
    }

    let layers =
        u16::try_from(selected.len()).map_err(|_| PleError::Import("too many layers".into()))?;
    let vocab = vocab_override.unwrap_or(rows);
    let header = PleHeader::new(layout, layers, rows)?.with_vocab(vocab);
    let mut builder = PleBuilder::create(output, header)?;
    let mut file = File::open(input)?;

    let payload_len = header.payload_len() as usize;
    let lb = layer_bytes as usize;
    let chunk_rows = ((4 * 1024 * 1024) / payload_len.max(1))
        .clamp(1, 4096)
        .min(rows as usize);
    let mut layer_bufs: Vec<Vec<u8>> = (0..selected.len())
        .map(|_| vec![0u8; chunk_rows * lb])
        .collect();
    let mut row_buf = vec![0u8; payload_len];
    let mut t0 = 0u32;
    while t0 < rows {
        let n = chunk_rows.min((rows - t0) as usize);
        for (l, tensor) in selected.iter().enumerate() {
            let off = tensor.info.data_offset + u64::from(t0) * u64::from(layer_bytes);
            let buf = &mut layer_bufs[l][..n * lb];
            read_exact_at(&mut file, off, buf)?;
        }
        for i in 0..n {
            for (l, layer_buf) in layer_bufs.iter().enumerate() {
                let src = &layer_buf[i * lb..(i + 1) * lb];
                row_buf[l * lb..(l + 1) * lb].copy_from_slice(src);
            }
            builder.write_row(&row_buf)?;
        }
        t0 += n as u32;
    }
    let final_header = builder.finish()?;
    let file_len = final_header.expected_file_len()?;
    Ok(PackSummary {
        header: final_header,
        source_format: source.format,
        tensor_names: names,
        file_len,
    })
}

fn resolve_layer_names(source: &SourceFile, spec: &PackSpec) -> Result<Vec<String>, PleError> {
    let mut names = Vec::new();
    match spec.layers {
        Some(0) => return Err(PleError::Import("layers must be > 0".into())),
        Some(count) => {
            for i in 0..count {
                let name = spec.pattern.replace("{layer}", &i.to_string());
                if source.find(&name).is_none() {
                    return Err(PleError::Import(format!(
                        "layer {i} tensor {name} not found"
                    )));
                }
                names.push(name);
            }
            let extra = spec.pattern.replace("{layer}", &count.to_string());
            if source.find(&extra).is_some() {
                return Err(PleError::Import(format!(
                    "configured layers {count} but tensor {extra} for layer {count} also exists"
                )));
            }
        }
        None => {
            for i in 0..u16::MAX {
                let name = spec.pattern.replace("{layer}", &i.to_string());
                if source.find(&name).is_none() {
                    break;
                }
                names.push(name);
            }
        }
    }
    if names.is_empty() {
        return Err(PleError::Import(format!(
            "no tensors matched pattern {} (expected layer 0)",
            spec.pattern
        )));
    }
    Ok(names)
}

#[cfg(unix)]
fn read_exact_at(file: &mut File, offset: u64, buf: &mut [u8]) -> Result<(), PleError> {
    use std::os::unix::fs::FileExt;
    file.read_exact_at(buf, offset)?;
    Ok(())
}

#[cfg(not(unix))]
fn read_exact_at(file: &mut File, offset: u64, buf: &mut [u8]) -> Result<(), PleError> {
    use std::io::{Read, Seek, SeekFrom};
    file.seek(SeekFrom::Start(offset))?;
    file.read_exact(buf)?;
    Ok(())
}
