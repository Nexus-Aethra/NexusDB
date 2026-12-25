use std::fs::File;
use std::io::Write;
use std::path::Path;

use nexusdb::{PleError, PleOpenOptions, PleTable, QuantId, RowLayout};

fn gguf_str(out: &mut Vec<u8>, s: &str) {
    out.extend_from_slice(&(s.len() as u64).to_le_bytes());
    out.extend_from_slice(s.as_bytes());
}

fn write_gguf_single(
    path: &Path,
    name: &str,
    dim: u64,
    rows: u64,
    type_code: u32,
    data: &[u8],
) {
    let mut out = Vec::new();
    out.extend_from_slice(b"GGUF");
    out.extend_from_slice(&3u32.to_le_bytes());
    out.extend_from_slice(&1u64.to_le_bytes()); // tensor count
    out.extend_from_slice(&1u64.to_le_bytes()); // kv count
    gguf_str(&mut out, "general.alignment");
    out.extend_from_slice(&4u32.to_le_bytes()); // u32
    out.extend_from_slice(&32u32.to_le_bytes());
    gguf_str(&mut out, name);
    out.extend_from_slice(&2u32.to_le_bytes());
    out.extend_from_slice(&dim.to_le_bytes());
    out.extend_from_slice(&rows.to_le_bytes());
    out.extend_from_slice(&type_code.to_le_bytes());
    out.extend_from_slice(&0u64.to_le_bytes()); // data offset 0
    let pad = (32 - (out.len() % 32)) % 32;
    out.extend(std::iter::repeat_n(0u8, pad));
    out.extend_from_slice(data);
    let mut f = File::create(path).unwrap();
    f.write_all(&out).unwrap();
}

fn row_pattern(row: usize, bytes: usize) -> Vec<u8> {
    (0..bytes)
        .map(|i| (row * 31 + i * 7 + 3) as u8)
        .collect()
}

#[test]
fn root_reexports_and_ple_table_hot_api_on_single_tensor_image() {
    fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<PleTable>();
    assert_send_sync::<nexusdb::PleImage>();

    let tmp = tempfile::tempdir().unwrap();
    let model = tmp.path().join("qwen4-single-like.gguf");
    let out = tmp.path().join("per_layer_token_embd_iq4_nl.ple");
    let rows = 12usize;
    let dim = 128usize;
    let layer_bytes = 72usize; // IQ4_NL: (128 / 32) * 18
    let mut raw = Vec::new();
    for row in 0..rows {
        raw.extend_from_slice(&row_pattern(row, layer_bytes));
    }
    write_gguf_single(
        &model,
        "per_layer_token_embd.weight",
        dim as u64,
        rows as u64,
        20, // IQ4_NL
        &raw,
    );

    // Use the root crate's ple re-export to run the single-tensor importer.
    let spec = nexusdb::ple::import::TensorPackSpec {
        layers: Some(1),
        dim: Some(128),
        rows: Some(rows as u32),
        vocab: None,
    };
    let summary = nexusdb::ple::import::pack_tensor(
        &model,
        &out,
        "per_layer_token_embd.weight",
        &spec,
    )
    .unwrap();
    assert_eq!(summary.header.layers, 1);
    assert_eq!(summary.header.layout, RowLayout::blocked(QuantId::Iq4Nl, 128));
    assert_eq!(summary.header.layer_bytes, 72);
    assert_eq!(summary.header.stride, 128);
    assert_eq!(summary.file_len, 4096 + rows as u64 * 128);
    assert_eq!(
        nexusdb::PleImage::open(&out, PleOpenOptions::default())
            .unwrap()
            .verify_data_crc()
            .map(|_| ())
            .unwrap(),
        ()
    );

    // First-class PleTable: borrow token/layer, prefetch, warmup, verify, stats.
    let table = PleTable::open(&out).unwrap();
    assert_eq!(table.layers(), 1);
    assert_eq!(table.rows(), rows as u32);
    assert_eq!(table.dim(), 128);
    assert_eq!(table.layer_bytes(), 72);
    assert_eq!(table.stride(), 128);
    assert_eq!(table.vocab(), rows as u32);
    assert_eq!(table.generation(), 0);
    for row in 0..rows {
        let expected = row_pattern(row, layer_bytes);
        assert_eq!(table.token(row as u32).unwrap(), expected.as_slice());
        assert_eq!(table.layer(row as u32, 0).unwrap(), expected.as_slice());
        assert!(matches!(
            table.layer(row as u32, 1),
            Err(PleError::LayerOutOfRange(1, 1))
        ));
    }
    assert!(matches!(
        table.token(rows as u32),
        Err(PleError::TokenOutOfRange(_, _))
    ));
    table.prefetch_token(0);
    table.prefetch_tokens(&[0, 1, rows as u32 - 1]);
    table.prefetch_tokens(&[rows as u32, rows as u32 + 5]); // out of range is a no-op
    let pages = table.warmup();
    assert!(pages > 0, "mmap warmup should touch pages");
    table.verify_data_crc().unwrap();
    let stats = table.stats();
    assert_eq!(stats.rows, rows as u32);
    assert_eq!(stats.layers, 1);
    assert_eq!(stats.dim, 128);
    assert_eq!(stats.layer_bytes, 72);
    assert_eq!(stats.stride, 128);
    assert_eq!(stats.vocab, rows as u32);
    assert_eq!(stats.layout, RowLayout::blocked(QuantId::Iq4Nl, 128));
    assert_eq!(stats.file_bytes, 4096 + rows as u64 * 128);
    assert_eq!(stats.path.as_deref(), Some(out.as_path()));

    // Corrupt data CRC is detected by verify_data_crc after mmap open.
    let corrupt = tmp.path().join("corrupt.ple");
    let mut bytes = std::fs::read(&out).unwrap();
    let last = bytes.len() - 1;
    bytes[last] ^= 0x55;
    std::fs::write(&corrupt, &bytes).unwrap();
    let bad = PleTable::open(&corrupt).unwrap();
    assert!(matches!(
        bad.verify_data_crc(),
        Err(PleError::DataCrcMismatch { .. })
    ));

    // Invalid files fail at open before any GPU/allocation work.
    let junk = tmp.path().join("junk.ple");
    std::fs::write(&junk, vec![0u8; 256]).unwrap();
    assert!(PleTable::open(&junk).is_err());
    assert!(PleTable::open(tmp.path().join("missing.ple")).is_err());
}
