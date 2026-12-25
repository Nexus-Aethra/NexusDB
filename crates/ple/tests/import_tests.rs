#![cfg(feature = "import")]

use std::fs::File;
use std::io::Write;
use std::path::Path;
use std::process::Command;

use ple::import::{PackSpec, SourceFormat, TensorDtype, TensorPackSpec, pack, pack_tensor, parse_source};
use ple::{OpenOptions, PleImage, QuantId, RowLayout};

fn write_safetensors(path: &Path, tensors: &[(&str, &str, Vec<u64>, Vec<u8>)]) {
    let mut header = serde_json::Map::new();
    let mut data = Vec::new();
    for (name, dtype, shape, bytes) in tensors {
        let begin = data.len() as u64;
        data.extend_from_slice(bytes);
        let end = data.len() as u64;
        header.insert(
            name.to_string(),
            serde_json::json!({
                "dtype": dtype,
                "shape": shape,
                "data_offsets": [begin, end],
            }),
        );
    }
    header.insert("__metadata__".into(), serde_json::json!({"format": "pt"}));
    let header_bytes = serde_json::to_vec(&serde_json::Value::Object(header)).unwrap();
    let mut f = File::create(path).unwrap();
    f.write_all(&(header_bytes.len() as u64).to_le_bytes())
        .unwrap();
    f.write_all(&header_bytes).unwrap();
    f.write_all(&data).unwrap();
}

struct GgufTensor {
    name: String,
    dims: Vec<u64>,
    type_code: u32,
    data: Vec<u8>,
}

fn gguf_str(out: &mut Vec<u8>, s: &str) {
    out.extend_from_slice(&(s.len() as u64).to_le_bytes());
    out.extend_from_slice(s.as_bytes());
}

fn align_up(v: u64, a: u64) -> u64 {
    v.div_ceil(a) * a
}

fn write_gguf(path: &Path, tensors: &[GgufTensor], alignment: u32) {
    let mut out = Vec::new();
    out.extend_from_slice(b"GGUF");
    out.extend_from_slice(&3u32.to_le_bytes());
    out.extend_from_slice(&(tensors.len() as u64).to_le_bytes());
    out.extend_from_slice(&4u64.to_le_bytes());

    gguf_str(&mut out, "general.alignment");
    out.extend_from_slice(&4u32.to_le_bytes());
    out.extend_from_slice(&alignment.to_le_bytes());

    gguf_str(&mut out, "general.architecture");
    out.extend_from_slice(&8u32.to_le_bytes());
    gguf_str(&mut out, "test-arch");

    gguf_str(&mut out, "tokenizer.ggml.tokens");
    out.extend_from_slice(&9u32.to_le_bytes());
    out.extend_from_slice(&8u32.to_le_bytes());
    out.extend_from_slice(&3u64.to_le_bytes());
    gguf_str(&mut out, "<unk>");
    gguf_str(&mut out, "hello");
    gguf_str(&mut out, "world");

    gguf_str(&mut out, "test.float");
    out.extend_from_slice(&6u32.to_le_bytes());
    out.extend_from_slice(&1.5f32.to_bits().to_le_bytes());

    let align = u64::from(alignment);
    let mut offset = 0u64;
    let mut offsets = Vec::new();
    for t in tensors {
        offsets.push(offset);
        offset = align_up(offset + t.data.len() as u64, align);
    }
    for (t, &off) in tensors.iter().zip(&offsets) {
        gguf_str(&mut out, &t.name);
        out.extend_from_slice(&(t.dims.len() as u32).to_le_bytes());
        for d in &t.dims {
            out.extend_from_slice(&d.to_le_bytes());
        }
        out.extend_from_slice(&t.type_code.to_le_bytes());
        out.extend_from_slice(&off.to_le_bytes());
    }
    let pad = (align - (out.len() as u64 % align)) % align;
    out.extend(vec![0u8; pad as usize]);
    let mut cursor = 0u64;
    for (t, &off) in tensors.iter().zip(&offsets) {
        if off > cursor {
            out.extend(vec![0u8; (off - cursor) as usize]);
            cursor = off;
        }
        out.extend_from_slice(&t.data);
        cursor += t.data.len() as u64;
    }
    std::fs::write(path, out).unwrap();
}

fn layer_pattern(layer: usize, row: usize, layer_bytes: usize) -> Vec<u8> {
    (0..layer_bytes)
        .map(|i| (layer * 17 + row * 13 + i * 7 + 1) as u8)
        .collect()
}

fn spec(pattern: &str) -> PackSpec {
    PackSpec {
        pattern: pattern.to_string(),
        layers: None,
        dim: None,
        rows: None,
        vocab: None,
    }
}

#[test]
fn safetensors_pack_roundtrip_and_overrides() {
    let tmp = tempfile::tempdir().unwrap();
    let model = tmp.path().join("model.safetensors");
    let out = tmp.path().join("model.ple");
    let rows = 5usize;
    let dim = 128usize;
    let layers = 3usize;
    let layer_bytes = dim * 2;
    let mut tensors: Vec<(String, String, Vec<u64>, Vec<u8>)> = Vec::new();
    for layer in 0..layers {
        let mut data = Vec::new();
        for row in 0..rows {
            data.extend_from_slice(&layer_pattern(layer, row, layer_bytes));
        }
        tensors.push((
            format!("blk.{layer}.ple.weight"),
            "BF16".to_string(),
            vec![rows as u64, dim as u64],
            data,
        ));
    }
    tensors.push((
        "norm.weight".to_string(),
        "F32".to_string(),
        vec![dim as u64],
        vec![0u8; dim * 4],
    ));
    tensors.push((
        "tokens.weight".to_string(),
        "I64".to_string(),
        vec![rows as u64, 2],
        vec![0u8; rows * 2 * 8],
    ));
    let refs: Vec<(&str, &str, Vec<u64>, Vec<u8>)> = tensors
        .iter()
        .map(|(n, d, s, b)| (n.as_str(), d.as_str(), s.clone(), b.clone()))
        .collect();
    write_safetensors(&model, &refs);

    let source = parse_source(&model).unwrap();
    assert_eq!(source.format, SourceFormat::Safetensors);
    assert_eq!(source.tensors.len(), 5);
    assert!(
        source
            .metadata
            .iter()
            .any(|(k, v)| k == "format" && v == "pt")
    );
    let t1 = source.find("blk.1.ple.weight").unwrap();
    assert_eq!(t1.layout, Some(RowLayout::dense(ple::Scalar::BF16, 128)));
    assert_eq!(t1.rows, Some(5));
    assert_eq!(t1.dim, Some(128));
    assert_eq!(t1.layer_bytes, Some(256));
    assert!(source.find("norm.weight").unwrap().layout.is_none());
    assert!(source.find("tokens.weight").unwrap().layout.is_none());

    let mut s = spec("blk.{layer}.ple.weight");
    s.vocab = Some(7);
    let summary = pack(&model, &out, &s).unwrap();
    assert_eq!(summary.header.layers, 3);
    assert_eq!(summary.header.rows, 5);
    assert_eq!(summary.header.dim(), 128);
    assert_eq!(summary.header.layer_bytes, 256);
    assert_eq!(summary.header.stride, 768);
    assert_eq!(summary.header.vocab, 7);
    assert_eq!(summary.tensor_names.len(), 3);

    let img = PleImage::open(&out, OpenOptions::default()).unwrap();
    assert_eq!(img.vocab(), 7);
    assert_eq!(img.generation(), 0);
    for row in 0..rows {
        let mut expected_token = Vec::new();
        for layer in 0..layers {
            let expected = layer_pattern(layer, row, layer_bytes);
            assert_eq!(
                img.layer(row as u32, layer as u16).unwrap(),
                expected.as_slice()
            );
            expected_token.extend_from_slice(&expected);
        }
        assert_eq!(img.token(row as u32).unwrap(), expected_token.as_slice());
    }
    img.verify_data_crc().unwrap();

    let mut bad_dim = spec("blk.{layer}.ple.weight");
    bad_dim.dim = Some(64);
    assert!(pack(&model, &out, &bad_dim).is_err());
    let mut bad_rows = spec("blk.{layer}.ple.weight");
    bad_rows.rows = Some(4);
    assert!(pack(&model, &out, &bad_rows).is_err());
    let mut bad_layers = spec("blk.{layer}.ple.weight");
    bad_layers.layers = Some(2);
    assert!(pack(&model, &out, &bad_layers).is_err());
    assert!(pack(&model, &out, &spec("blk.{i}.ple.weight")).is_err());
    assert!(pack(&model, &out, &spec("missing.{layer}")).is_err());
}

#[test]
fn safetensors_malformed_files_are_rejected() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("bad.safetensors");

    std::fs::write(&path, [0u8; 4]).unwrap();
    assert!(parse_source(&path).is_err());

    let mut f = File::create(&path).unwrap();
    f.write_all(&100u64.to_le_bytes()).unwrap();
    f.write_all(b"{}").unwrap();
    drop(f);
    assert!(parse_source(&path).is_err());

    let mut f = File::create(&path).unwrap();
    let hdr = b"{not-json}";
    f.write_all(&(hdr.len() as u64).to_le_bytes()).unwrap();
    f.write_all(hdr).unwrap();
    drop(f);
    assert!(parse_source(&path).is_err());

    let header = serde_json::json!({
        "w": {"dtype": "BF16", "shape": [2, 4], "data_offsets": [0, 999]}
    });
    let bytes = serde_json::to_vec(&header).unwrap();
    let mut f = File::create(&path).unwrap();
    f.write_all(&(bytes.len() as u64).to_le_bytes()).unwrap();
    f.write_all(&bytes).unwrap();
    f.write_all(&[0u8; 16]).unwrap();
    drop(f);
    assert!(parse_source(&path).is_err());

    let header = serde_json::json!({
        "w": {"dtype": "BF16", "shape": [2, 4], "data_offsets": [8, 0]}
    });
    let bytes = serde_json::to_vec(&header).unwrap();
    let mut f = File::create(&path).unwrap();
    f.write_all(&(bytes.len() as u64).to_le_bytes()).unwrap();
    f.write_all(&bytes).unwrap();
    f.write_all(&[0u8; 16]).unwrap();
    drop(f);
    assert!(parse_source(&path).is_err());

    let header = serde_json::json!({
        "w": {"dtype": "BF16", "shape": [2, 4], "data_offsets": [0, 10]}
    });
    let bytes = serde_json::to_vec(&header).unwrap();
    let mut f = File::create(&path).unwrap();
    f.write_all(&(bytes.len() as u64).to_le_bytes()).unwrap();
    f.write_all(&bytes).unwrap();
    f.write_all(&[0u8; 10]).unwrap();
    drop(f);
    assert!(parse_source(&path).is_err());
}

#[test]
fn gguf_pack_iq4_nl_roundtrip() {
    let tmp = tempfile::tempdir().unwrap();
    let model = tmp.path().join("model.gguf");
    let out = tmp.path().join("model.ple");
    let rows = 4usize;
    let dim = 128usize;
    let layers = 3usize;
    let layer_bytes = 72usize;
    let mut tensors = Vec::new();
    for layer in 0..layers {
        let mut data = Vec::new();
        for row in 0..rows {
            data.extend_from_slice(&layer_pattern(layer, row, layer_bytes));
        }
        tensors.push(GgufTensor {
            name: format!("blk.{layer}.ple.weight"),
            dims: vec![dim as u64, rows as u64],
            type_code: 20,
            data,
        });
    }
    tensors.push(GgufTensor {
        name: "output_norm.weight".to_string(),
        dims: vec![dim as u64],
        type_code: 0,
        data: vec![0u8; dim * 4],
    });
    write_gguf(&model, &tensors, 32);

    let source = parse_source(&model).unwrap();
    assert_eq!(source.format, SourceFormat::Gguf);
    assert_eq!(source.tensors.len(), 4);
    assert!(
        source
            .metadata
            .iter()
            .any(|(k, v)| k == "general.alignment" && v == "32")
    );
    assert!(
        source
            .metadata
            .iter()
            .any(|(k, v)| k == "general.architecture" && v == "test-arch")
    );
    assert!(
        source
            .metadata
            .iter()
            .any(|(k, v)| { k == "tokenizer.ggml.tokens" && v == "<array type=8 len=3>" })
    );
    assert!(
        source
            .metadata
            .iter()
            .any(|(k, v)| k == "test.float" && v == "1.5")
    );
    let t = source.find("blk.0.ple.weight").unwrap();
    assert_eq!(t.layout, Some(RowLayout::blocked(QuantId::Iq4Nl, 128)));
    assert_eq!(t.rows, Some(4));
    assert_eq!(t.dim, Some(128));
    assert_eq!(t.layer_bytes, Some(72));
    assert_eq!(t.byte_len, Some(4 * 72));
    assert!(matches!(t.dtype, TensorDtype::Blocked(QuantId::Iq4Nl)));
    assert!(source.find("output_norm.weight").unwrap().layout.is_none());

    let summary = pack(&model, &out, &spec("blk.{layer}.ple.weight")).unwrap();
    assert_eq!(summary.header.layers, 3);
    assert_eq!(summary.header.rows, 4);
    assert_eq!(summary.header.dim(), 128);
    assert_eq!(summary.header.layer_bytes, 72);
    assert_eq!(summary.header.stride, 256);
    assert_eq!(summary.header.vocab, 4);
    assert_eq!(summary.header.padding_len(), 40);

    let img = PleImage::open(&out, OpenOptions::default()).unwrap();
    for row in 0..rows {
        for layer in 0..layers {
            let expected = layer_pattern(layer, row, layer_bytes);
            assert_eq!(
                img.layer(row as u32, layer as u16).unwrap(),
                expected.as_slice()
            );
        }
        assert_eq!(img.token(row as u32).unwrap().len(), 216);
    }
    img.verify_data_crc().unwrap();
}

#[test]
fn gguf_pack_q4_k_and_unsupported_tensors() {
    let tmp = tempfile::tempdir().unwrap();
    let model = tmp.path().join("q4k.gguf");
    let out = tmp.path().join("q4k.ple");
    let rows = 2usize;
    let dim = 256usize;
    let layer_bytes = 144usize;
    let mut tensors = Vec::new();
    for layer in 0..2usize {
        let mut data = Vec::new();
        for row in 0..rows {
            data.extend_from_slice(&layer_pattern(layer, row, layer_bytes));
        }
        tensors.push(GgufTensor {
            name: format!("blk.{layer}.ple.weight"),
            dims: vec![dim as u64, rows as u64],
            type_code: 12,
            data,
        });
    }
    tensors.push(GgufTensor {
        name: "weird.weight".to_string(),
        dims: vec![4, 4],
        type_code: 99,
        data: Vec::new(),
    });
    tensors.push(GgufTensor {
        name: "f64.weight".to_string(),
        dims: vec![2, 2],
        type_code: 28,
        data: vec![0u8; 32],
    });
    write_gguf(&model, &tensors, 32);

    let source = parse_source(&model).unwrap();
    let weird = source.find("weird.weight").unwrap();
    assert!(weird.layout.is_none());
    assert_eq!(weird.dtype.label(), "ggml_type(99)");
    let f64_t = source.find("f64.weight").unwrap();
    assert!(f64_t.layout.is_none());
    assert_eq!(f64_t.dtype.label(), "ggml_type(28)");

    let summary = pack(&model, &out, &spec("blk.{layer}.ple.weight")).unwrap();
    assert_eq!(summary.header.layout, RowLayout::blocked(QuantId::Q4K, 256));
    assert_eq!(summary.header.layer_bytes, 144);
    assert_eq!(summary.header.stride, 320);
    let img = PleImage::open(&out, OpenOptions::default()).unwrap();
    assert_eq!(
        img.layer(1, 1).unwrap(),
        layer_pattern(1, 1, layer_bytes).as_slice()
    );

    assert!(pack(&model, &out, &spec("weird.weight")).is_err());
    assert!(pack(&model, &out, &spec("f64.{layer}")).is_err());
}

#[test]
fn gguf_mixed_layer_layouts_are_rejected() {
    let tmp = tempfile::tempdir().unwrap();
    let model = tmp.path().join("mixed.gguf");
    let out = tmp.path().join("mixed.ple");
    let rows = 2usize;
    let dim = 128usize;
    let layer_bytes = 72usize;
    let mut tensors = Vec::new();
    for layer in 0..2usize {
        let mut data = Vec::new();
        for row in 0..rows {
            data.extend_from_slice(&layer_pattern(layer, row, layer_bytes));
        }
        tensors.push(GgufTensor {
            name: format!("blk.{layer}.ple.weight"),
            dims: vec![dim as u64, rows as u64],
            type_code: if layer == 0 { 2 } else { 20 },
            data,
        });
    }
    write_gguf(&model, &tensors, 32);
    let err = pack(&model, &out, &spec("blk.{layer}.ple.weight")).unwrap_err();
    assert!(
        err.to_string().contains("layout mismatch"),
        "unexpected error: {err}"
    );
    assert!(!out.exists());
}

#[test]
fn gguf_malformed_files_are_rejected() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("bad.gguf");

    std::fs::write(&path, b"NOPE").unwrap();
    assert!(parse_source(&path).is_err());

    let mut buf = Vec::new();
    buf.extend_from_slice(b"GGUF");
    buf.extend_from_slice(&9u32.to_le_bytes());
    buf.extend_from_slice(&0u64.to_le_bytes());
    buf.extend_from_slice(&0u64.to_le_bytes());
    std::fs::write(&path, &buf).unwrap();
    assert!(parse_source(&path).is_err());

    let mut buf = Vec::new();
    buf.extend_from_slice(b"GGUF");
    buf.extend_from_slice(&3u32.to_le_bytes());
    buf.extend_from_slice(&u64::MAX.to_le_bytes());
    buf.extend_from_slice(&0u64.to_le_bytes());
    std::fs::write(&path, &buf).unwrap();
    assert!(parse_source(&path).is_err());

    let mut buf = Vec::new();
    buf.extend_from_slice(b"GGUF");
    buf.extend_from_slice(&3u32.to_le_bytes());
    buf.extend_from_slice(&0u64.to_le_bytes());
    buf.extend_from_slice(&1u64.to_le_bytes());
    gguf_str(&mut buf, "x");
    buf.extend_from_slice(&77u32.to_le_bytes());
    std::fs::write(&path, &buf).unwrap();
    assert!(parse_source(&path).is_err());

    let mut buf = Vec::new();
    buf.extend_from_slice(b"GGUF");
    buf.extend_from_slice(&3u32.to_le_bytes());
    buf.extend_from_slice(&0u64.to_le_bytes());
    buf.extend_from_slice(&1u64.to_le_bytes());
    gguf_str(&mut buf, "x");
    buf.extend_from_slice(&9u32.to_le_bytes());
    buf.extend_from_slice(&0u32.to_le_bytes());
    buf.extend_from_slice(&u64::MAX.to_le_bytes());
    std::fs::write(&path, &buf).unwrap();
    assert!(parse_source(&path).is_err());

    std::fs::write(&path, b"GGUF").unwrap();
    assert!(parse_source(&path).is_err());
}

#[test]
fn cli_inspect_and_pack() {
    let tmp = tempfile::tempdir().unwrap();
    let model = tmp.path().join("cli.gguf");
    let out = tmp.path().join("cli.ple");
    let rows = 2usize;
    let dim = 128usize;
    let layer_bytes = 72usize;
    let mut tensors = Vec::new();
    for layer in 0..2usize {
        let mut data = Vec::new();
        for row in 0..rows {
            data.extend_from_slice(&layer_pattern(layer, row, layer_bytes));
        }
        tensors.push(GgufTensor {
            name: format!("blk.{layer}.ple.weight"),
            dims: vec![dim as u64, rows as u64],
            type_code: 20,
            data,
        });
    }
    write_gguf(&model, &tensors, 32);

    let bin = env!("CARGO_BIN_EXE_ple_tool");
    let inspect = Command::new(bin)
        .args(["inspect", model.to_str().unwrap(), "--filter", "blk."])
        .output()
        .unwrap();
    assert!(
        inspect.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&inspect.stderr)
    );
    let stdout = String::from_utf8_lossy(&inspect.stdout);
    assert!(stdout.contains("format: gguf"));
    assert!(stdout.contains("blk.0.ple.weight"));
    assert!(stdout.contains("blk.1.ple.weight"));

    let pack_out = Command::new(bin)
        .args([
            "pack",
            "--in",
            model.to_str().unwrap(),
            "--out",
            out.to_str().unwrap(),
            "--pattern",
            "blk.{layer}.ple.weight",
            "--layers",
            "2",
        ])
        .output()
        .unwrap();
    assert!(
        pack_out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&pack_out.stderr)
    );
    let img = PleImage::open(&out, OpenOptions::default()).unwrap();
    assert_eq!(img.layers(), 2);
    assert_eq!(img.rows(), 2);

    let bad = Command::new(bin).args(["nope"]).output().unwrap();
    assert!(!bad.status.success());
}

#[test]
fn single_tensor_qwen4_style_pack_safetensors_and_gguf() {
    let tmp = tempfile::tempdir().unwrap();

    // Safetensors: single tensor named per_layer_token_embd.weight, BF16 [rows, 128].
    let st_model = tmp.path().join("single.safetensors");
    let st_out = tmp.path().join("single-st.ple");
    let rows = 6usize;
    let dim = 128usize;
    let layer_bytes = dim * 2;
    let mut data = Vec::new();
    for row in 0..rows {
        data.extend_from_slice(&layer_pattern(0, row, layer_bytes));
    }
    write_safetensors(
        &st_model,
        &[(
            "per_layer_token_embd.weight",
            "BF16",
            vec![rows as u64, dim as u64],
            data,
        )],
    );
    let spec = TensorPackSpec {
        layers: Some(1),
        dim: Some(128),
        rows: Some(6),
        vocab: Some(1234),
    };
    let summary = pack_tensor(
        &st_model,
        &st_out,
        "per_layer_token_embd.weight",
        &spec,
    )
    .unwrap();
    assert_eq!(summary.tensor_names, vec!["per_layer_token_embd.weight"]);
    assert_eq!(summary.source_format, SourceFormat::Safetensors);
    assert_eq!(summary.header.layers, 1);
    assert_eq!(summary.header.rows, rows as u32);
    assert_eq!(summary.header.dim(), 128);
    assert_eq!(summary.header.layer_bytes, 256);
    assert_eq!(summary.header.stride, 256);
    assert_eq!(summary.header.vocab, 1234);
    assert_eq!(
        summary.file_len,
        4096 + rows as u64 * 256,
        "single-layer dense stride"
    );
    let img = PleImage::open(&st_out, OpenOptions::default()).unwrap();
    assert_eq!(img.layers(), 1);
    assert_eq!(img.rows(), rows as u32);
    assert_eq!(img.stride(), 256);
    for row in 0..rows {
        let expected = layer_pattern(0, row, layer_bytes);
        assert_eq!(img.token(row as u32).unwrap(), expected.as_slice());
        assert_eq!(img.layer(row as u32, 0).unwrap(), expected.as_slice());
        assert!(img.layer(row as u32, 1).is_err());
    }
    img.verify_data_crc().unwrap();

    // GGUF: Qwen4-shaped single tensor name with IQ4_NL (32 elems / 18 bytes).
    let gguf_model = tmp.path().join("qwen4-like.gguf");
    let gguf_out = tmp.path().join("qwen4-like.ple");
    let rows = 8usize;
    let dim = 128usize;
    let layer_bytes = 72usize; // (128/32)*18
    let mut data = Vec::new();
    for row in 0..rows {
        data.extend_from_slice(&layer_pattern(0, row, layer_bytes));
    }
    write_gguf(
        &gguf_model,
        &[GgufTensor {
            name: "per_layer_token_embd.weight".to_string(),
            dims: vec![dim as u64, rows as u64],
            type_code: 20, // IQ4_NL
            data,
        }],
        32,
    );
    let source = parse_source(&gguf_model).unwrap();
    let info = source.find("per_layer_token_embd.weight").unwrap();
    assert_eq!(info.layout, Some(RowLayout::blocked(QuantId::Iq4Nl, 128)));
    let gguf_spec = TensorPackSpec::default();
    let summary = pack_tensor(
        &gguf_model,
        &gguf_out,
        "per_layer_token_embd.weight",
        &gguf_spec,
    )
    .unwrap();
    assert_eq!(summary.header.layers, 1);
    assert_eq!(summary.header.rows, rows as u32);
    assert_eq!(summary.header.dim(), 128);
    assert_eq!(summary.header.layer_bytes, 72);
    assert_eq!(summary.header.stride, 128); // align64(1*72)
    assert_eq!(summary.header.padding_len(), 56);
    assert_eq!(summary.file_len, 4096 + rows as u64 * 128);
    let img = PleImage::open(&gguf_out, OpenOptions::default()).unwrap();
    for row in 0..rows {
        let expected = layer_pattern(0, row, layer_bytes);
        assert_eq!(img.token(row as u32).unwrap(), expected.as_slice());
        assert_eq!(img.layer(row as u32, 0).unwrap(), expected.as_slice());
        assert!(img.layer(row as u32, 1).is_err());
    }
    img.verify_data_crc().unwrap();

    // Failures never clobber an existing output and leave no temp files.
    let before = std::fs::read(&gguf_out).unwrap();
    let bad_spec = TensorPackSpec {
        layers: Some(2),
        ..TensorPackSpec::default()
    };
    let err = pack_tensor(
        &gguf_model,
        &gguf_out,
        "per_layer_token_embd.weight",
        &bad_spec,
    )
    .unwrap_err();
    assert!(err.to_string().contains("layers=1"), "unexpected: {err}");
    let missing = pack_tensor(
        &gguf_model,
        &gguf_out,
        "missing.weight",
        &TensorPackSpec::default(),
    )
    .unwrap_err();
    assert!(missing.to_string().contains("not found"));
    let wrong_dim = TensorPackSpec {
        dim: Some(256),
        ..TensorPackSpec::default()
    };
    assert!(
        pack_tensor(
            &gguf_model,
            &gguf_out,
            "per_layer_token_embd.weight",
            &wrong_dim
        )
        .is_err()
    );
    assert_eq!(std::fs::read(&gguf_out).unwrap(), before);
    for entry in std::fs::read_dir(tmp.path()).unwrap() {
        let name = entry.unwrap().file_name().to_string_lossy().into_owned();
        assert!(
            !name.ends_with(".tmp"),
            "leftover temp file after failed/atomic pack: {name}"
        );
    }
}

#[test]
fn cli_pack_single_tensor_flag() {
    let tmp = tempfile::tempdir().unwrap();
    let model = tmp.path().join("cli-single.gguf");
    let out = tmp.path().join("cli-single.ple");
    let rows = 3usize;
    let dim = 128usize;
    let layer_bytes = 72usize;
    let mut data = Vec::new();
    for row in 0..rows {
        data.extend_from_slice(&layer_pattern(0, row, layer_bytes));
    }
    write_gguf(
        &model,
        &[GgufTensor {
            name: "per_layer_token_embd.weight".to_string(),
            dims: vec![dim as u64, rows as u64],
            type_code: 20,
            data,
        }],
        32,
    );
    let bin = env!("CARGO_BIN_EXE_ple_tool");
    let output = Command::new(bin)
        .args([
            "pack",
            "--in",
            model.to_str().unwrap(),
            "--out",
            out.to_str().unwrap(),
            "--tensor",
            "per_layer_token_embd.weight",
            "--vocab",
            "4321",
            "--layers",
            "1",
        ])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("layers: 1"), "stdout: {stdout}");
    assert!(stdout.contains("per_layer_token_embd.weight"));
    let img = PleImage::open(&out, OpenOptions::default()).unwrap();
    assert_eq!(img.layers(), 1);
    assert_eq!(img.rows(), rows as u32);
    assert_eq!(img.vocab(), 4321);
    assert_eq!(img.layer(rows as u32 - 1, 0).unwrap(), layer_pattern(0, rows - 1, layer_bytes).as_slice());
    img.verify_data_crc().unwrap();

    // --pattern and --tensor are mutually exclusive.
    let bad_both_path = tmp.path().join("both.ple");
    let both = Command::new(bin)
        .args([
            "pack",
            "--in",
            model.to_str().unwrap(),
            "--out",
            bad_both_path.to_str().unwrap(),
            "--pattern",
            "blk.{layer}.ple.weight",
            "--tensor",
            "per_layer_token_embd.weight",
        ])
        .output()
        .unwrap();
    assert!(!both.status.success());
    assert!(String::from_utf8_lossy(&both.stderr).contains("either --pattern or --tensor"));
    assert!(!bad_both_path.exists());

    // layers != 1 is rejected for --tensor.
    let bad_layers_path = tmp.path().join("bad-layers.ple");
    let bad_layers = Command::new(bin)
        .args([
            "pack",
            "--in",
            model.to_str().unwrap(),
            "--out",
            bad_layers_path.to_str().unwrap(),
            "--tensor",
            "per_layer_token_embd.weight",
            "--layers",
            "2",
        ])
        .output()
        .unwrap();
    assert!(!bad_layers.status.success());
    assert!(String::from_utf8_lossy(&bad_layers.stderr).contains("layers=1"));
    assert!(!bad_layers_path.exists());

    let missing = Command::new(bin)
        .args([
            "pack",
            "--in",
            model.to_str().unwrap(),
            "--out",
            bad_layers_path.to_str().unwrap(),
            "--tensor",
            "missing.weight",
        ])
        .output()
        .unwrap();
    assert!(!missing.status.success());
    assert!(String::from_utf8_lossy(&missing.stderr).contains("not found"));
    assert!(!bad_layers_path.exists());
}
