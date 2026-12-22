use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread;
use std::time::Instant;

use network::protocol::{Request, Response};

use super::{decode_response, encode_request};

pub(super) fn run(addr: SocketAddr, num_clients: usize, verify_keys: Vec<Vec<u8>>) -> u64 {
    // ========== Phase 4: verify ==========
    println!("[phase 4] verify: 重读 {} put 的 key...", verify_keys.len());
    let barrier_v = Arc::new(std::sync::Barrier::new(num_clients));
    let verify_errors = Arc::new(AtomicU64::new(0));
    let check_start = Instant::now();
    let handles: Vec<_> = (0..num_clients)
        .map(|tid| {
            let verify_errors = verify_errors.clone();
            let barrier_v = barrier_v.clone();
            let keys = verify_keys.clone();
            thread::Builder::new()
                .name(format!("verify-client-{tid}"))
                .stack_size(4 * 1024 * 1024)
                .spawn(move || {
                    let mut stream = TcpStream::connect(addr).expect("connect");
                    stream.set_nodelay(true).ok();
                    barrier_v.wait();
                    let mut buf = [0u8; 4096];
                    for (i, key) in keys.iter().enumerate() {
                        if i % num_clients != tid {
                            continue;
                        }
                        let req = encode_request(0, &Request::Get { key: key.clone() });
                        stream.write_all(&req).ok();
                        stream.flush().ok();
                        let n = stream.read(&mut buf).unwrap_or(0);
                        if n == 0 {
                            verify_errors.fetch_add(1, Ordering::Relaxed);
                            continue;
                        }
                        match decode_response(&buf[..n]) {
                            Ok((_, Response::Get(Some(_)))) => {}
                            Ok((_, Response::Get(None))) => {
                                verify_errors.fetch_add(1, Ordering::Relaxed);
                                if verify_errors.load(Ordering::Relaxed) <= 3 {
                                    let k = String::from_utf8_lossy(key);
                                    eprintln!("[verify] conn-tid {tid} key {k} missing");
                                }
                            }
                            Ok(_) => {}
                            Err(e) => {
                                verify_errors.fetch_add(1, Ordering::Relaxed);
                                if verify_errors.load(Ordering::Relaxed) <= 3 {
                                    eprintln!(
                                        "[verify] conn-tid {tid} err on {:?}: {e}",
                                        String::from_utf8_lossy(key)
                                    );
                                }
                            }
                        }
                    }
                })
                .expect("spawn")
        })
        .collect();
    for h in handles {
        h.join().expect("join");
    }
    let verify_errors = verify_errors.load(Ordering::Relaxed);
    println!(
        "[phase 4] done in {:.3}s, verify errors: {verify_errors}/{}",
        check_start.elapsed().as_secs_f64(),
        verify_keys.len()
    );
    println!();
    verify_errors
}
