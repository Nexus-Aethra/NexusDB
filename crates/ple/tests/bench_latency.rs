//! Local latency benchmark (ignored by default):
//! `cargo test -p ple --release --test bench_latency -- --ignored --nocapture`

use std::hint::black_box;
use std::sync::Arc;
use std::time::Instant;

use ple::{OpenOptions, PleBuilder, PleHeader, PleImage, QuantId, RowLayout};

fn env_usize(name: &str, default: usize) -> usize {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

fn percentile(sorted: &[u64], p: f64) -> u64 {
    if sorted.is_empty() {
        return 0;
    }
    let rank = (p * sorted.len() as f64).ceil() as usize;
    let idx = rank.saturating_sub(1).min(sorted.len() - 1);
    sorted[idx]
}

#[test]
#[ignore]
fn bench_token_gather_latency() {
    let rows = env_usize("PLE_BENCH_ROWS", 100_000);
    let iters = env_usize("PLE_BENCH_ITERS", 200_000);
    let layers = 16u16;
    let dim = 128u32;
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("bench.ple");

    let header =
        PleHeader::new(RowLayout::blocked(QuantId::Iq4Nl, dim), layers, rows as u32).unwrap();
    let payload = header.payload_len() as usize;
    let mut builder = PleBuilder::create(&path, header).unwrap();
    let row = vec![0x5Au8; payload];
    let build_start = Instant::now();
    for _ in 0..rows {
        builder.write_row(&row).unwrap();
    }
    builder.finish().unwrap();
    eprintln!(
        "built rows={rows} payload={payload}B file={:.1} MiB in {:.2?}",
        std::fs::metadata(&path).unwrap().len() as f64 / (1024.0 * 1024.0),
        build_start.elapsed()
    );

    let open_start = Instant::now();
    let img = PleImage::open(&path, OpenOptions::default()).unwrap();
    eprintln!("open+populate: {:.2?}", open_start.elapsed());

    let mut state = 0x9E37_79B9_7F4A_7C15u64;
    let mut ids = Vec::with_capacity(iters);
    for _ in 0..iters {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        ids.push((state % rows as u64) as u32);
    }

    let mut dst = vec![0u8; payload];
    let mut timings = Vec::with_capacity(iters);
    let total_start = Instant::now();
    for &id in &ids {
        let t0 = Instant::now();
        let row = img.token(id).unwrap();
        dst.copy_from_slice(row);
        timings.push(t0.elapsed().as_nanos() as u64);
        black_box(&dst);
    }
    let total = total_start.elapsed();
    timings.sort_unstable();
    eprintln!(
        "single-thread copy: avg={:.1}ns p50={}ns p95={}ns p99={}ns max={}ns",
        total.as_nanos() as f64 / iters as f64,
        percentile(&timings, 0.50),
        percentile(&timings, 0.95),
        percentile(&timings, 0.99),
        timings.last().copied().unwrap_or(0)
    );

    let mut slice_timings = Vec::with_capacity(iters);
    for &id in &ids {
        let t0 = Instant::now();
        let row = img.token(id).unwrap();
        black_box(row);
        slice_timings.push(t0.elapsed().as_nanos() as u64);
    }
    slice_timings.sort_unstable();
    eprintln!(
        "single-thread slice: p50={}ns p99={}ns",
        percentile(&slice_timings, 0.50),
        percentile(&slice_timings, 0.99)
    );

    let img = Arc::new(img);
    let threads = 4usize;
    let per_thread = iters / threads;
    let start = Instant::now();
    let handles: Vec<_> = (0..threads)
        .map(|ti| {
            let img = Arc::clone(&img);
            let ids = ids.clone();
            std::thread::spawn(move || {
                let mut dst = vec![0u8; payload];
                for &id in &ids[ti * per_thread..(ti + 1) * per_thread] {
                    dst.copy_from_slice(img.token(id).unwrap());
                    black_box(&dst);
                }
            })
        })
        .collect();
    for h in handles {
        h.join().unwrap();
    }
    let elapsed = start.elapsed();
    eprintln!(
        "{threads}-thread copy: {:.2} GB/s, {:.1}ns/token effective",
        (per_thread * threads * payload) as f64 / elapsed.as_secs_f64() / 1e9,
        elapsed.as_nanos() as f64 / (per_thread * threads) as f64
    );
}
