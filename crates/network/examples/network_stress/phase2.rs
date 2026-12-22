use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Instant;

use network::protocol::{Request, Response};

use super::{VALUE_LEN, decode_response, encode_request};

pub(super) struct Phase2Result {
    pub(super) ops_per_sec: f64,
    pub(super) errs: u64,
    pub(super) agg_lats: Arc<Mutex<Vec<(u8, f64)>>>,
}

pub(super) fn run(
    addr: SocketAddr,
    num_clients: usize,
    ops_phase2: usize,
    pipeline: usize,
) -> Phase2Result {
    // ========== Phase 2: mixed workload ==========
    println!(
        "[phase 2] mixed: {num_clients} clients × {ops_phase2} ops, 50/30/20 (put/get/delete) ..."
    );
    let barrier = Arc::new(std::sync::Barrier::new(num_clients));
    let total_put = Arc::new(AtomicU64::new(0));
    let total_get = Arc::new(AtomicU64::new(0));
    let total_delete = Arc::new(AtomicU64::new(0));
    let total_errors = Arc::new(AtomicU64::new(0));
    let phase_start = Arc::new(Mutex::new(Instant::now()));
    let agg_lats = Arc::new(Mutex::new(Vec::<(u8, f64)>::with_capacity(
        ops_phase2 * num_clients,
    )));
    let handles: Vec<_> = (0..num_clients)
        .map(|tid| {
            let barrier = barrier.clone();
            let total_put = total_put.clone();
            let total_get = total_get.clone();
            let total_delete = total_delete.clone();
            let total_errors = total_errors.clone();
            let phase_start = phase_start.clone();
            let agg_lats = agg_lats.clone();
            thread::Builder::new()
                .name(format!("client-{tid}"))
                .stack_size(4 * 1024 * 1024)
                .spawn(move || {
                    let mut stream = TcpStream::connect(addr).expect("connect");
                    stream.set_nodelay(true).ok();
                    barrier.wait();
                    *phase_start.lock().unwrap() = Instant::now();

                    let mut rng_state: u64 = 0x12345678_9ABCDEF0u64
                        .wrapping_add((tid as u64).wrapping_mul(0x9E3779B97F4A7C15u64));
                    let mut next = || {
                        rng_state = rng_state
                            .wrapping_mul(6364136223846793005)
                            .wrapping_add(1442695040888963407);
                        rng_state
                    };

                    let mut tmp = [0u8; 16384];
                    let mut recv_buf: Vec<u8> = Vec::with_capacity(64 * 1024);
                    let mut local_lats = Vec::with_capacity(ops_phase2);
                    let mut sent_total = 0usize;

                    // pipeline 模式: 一次发 pipeline 个请求, 再收 pipeline 个回复
                    while sent_total < ops_phase2 {
                        let batch_n = pipeline.min(ops_phase2 - sent_total);
                        let mut op_types = Vec::with_capacity(batch_n);
                        let mut out = Vec::with_capacity(batch_n * 64);
                        for _ in 0..batch_n {
                            let i = sent_total;
                            let r = (next() >> 32) % 100;
                            let op = if r < 60 {
                                0
                            } else if r < 85 {
                                1
                            } else {
                                2
                            };
                            let key = format!("t{tid}_{i:08}");
                            let kb = key.as_bytes();
                            let req = match op {
                                0 => {
                                    let v = vec![((next() >> 32) & 0xFF) as u8; VALUE_LEN];
                                    encode_request(
                                        i as u64,
                                        &Request::Put {
                                            key: kb.to_vec(),
                                            value: v,
                                        },
                                    )
                                }
                                1 => encode_request(i as u64, &Request::Get { key: kb.to_vec() }),
                                _ => {
                                    encode_request(i as u64, &Request::Delete { key: kb.to_vec() })
                                }
                            };
                            out.extend_from_slice(&req);
                            op_types.push(op as u8);
                            sent_total += 1;
                        }

                        let batch_start = Instant::now();
                        if stream.write_all(&out).is_err() {
                            total_errors.fetch_add(batch_n as u64, Ordering::Relaxed);
                            continue;
                        }

                        // 收 batch_n 个完整回复帧 (帧重组)
                        let mut got = 0usize;
                        let mut failed = false;
                        while got < batch_n {
                            // 先尝试从 recv_buf 解帧
                            let mut progressed = true;
                            while got < batch_n && progressed {
                                progressed = false;
                                if recv_buf.len() >= 4 {
                                    let total_len =
                                        u32::from_be_bytes(recv_buf[0..4].try_into().unwrap())
                                            as usize;
                                    if total_len >= 4 && recv_buf.len() >= total_len {
                                        match decode_response(&recv_buf[..total_len]) {
                                            Ok((_rid, resp)) => {
                                                match resp {
                                                    Response::PutOk => {
                                                        total_put.fetch_add(1, Ordering::Relaxed);
                                                    }
                                                    Response::Get(_) => {
                                                        total_get.fetch_add(1, Ordering::Relaxed);
                                                    }
                                                    Response::DeleteOk => {
                                                        total_delete
                                                            .fetch_add(1, Ordering::Relaxed);
                                                    }
                                                    Response::Error(_) => {
                                                        total_errors
                                                            .fetch_add(1, Ordering::Relaxed);
                                                    }
                                                }
                                                got += 1;
                                                progressed = true;
                                            }
                                            Err(_) => {
                                                total_errors.fetch_add(1, Ordering::Relaxed);
                                                got += 1;
                                                progressed = true;
                                            }
                                        }
                                        recv_buf.drain(..total_len);
                                    }
                                }
                            }
                            if got >= batch_n {
                                break;
                            }
                            // 需要更多字节
                            match stream.read(&mut tmp) {
                                Ok(0) => {
                                    failed = true;
                                    break;
                                }
                                Ok(n) => recv_buf.extend_from_slice(&tmp[..n]),
                                Err(ref e) if e.kind() == std::io::ErrorKind::Interrupted => {
                                    continue;
                                }
                                Err(_) => {
                                    failed = true;
                                    break;
                                }
                            }
                        }
                        if failed {
                            total_errors.fetch_add((batch_n - got) as u64, Ordering::Relaxed);
                        }
                        // 均摊延迟
                        let per_op = batch_start.elapsed().as_secs_f64() / batch_n as f64;
                        for op in &op_types {
                            local_lats.push((*op, per_op));
                        }
                    }
                    agg_lats.lock().unwrap().extend(local_lats);
                })
                .expect("spawn")
        })
        .collect();
    for h in handles {
        h.join().expect("join");
    }
    let phase_elapsed = phase_start.lock().unwrap().elapsed();
    let p = total_put.load(Ordering::Relaxed);
    let g = total_get.load(Ordering::Relaxed);
    let d = total_delete.load(Ordering::Relaxed);
    let errs = total_errors.load(Ordering::Relaxed);
    let tot = p + g + d;
    let ops_per_sec = tot as f64 / phase_elapsed.as_secs_f64();
    println!(
        "[phase 2] done in {:.3}s, ops={tot}, ops/sec={:.0}, put/get/del = {p}/{g}/{d}, errors={errs}",
        phase_elapsed.as_secs_f64(),
        ops_per_sec
    );
    println!();
    Phase2Result {
        ops_per_sec,
        errs,
        agg_lats,
    }
}
