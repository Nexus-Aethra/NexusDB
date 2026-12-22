use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread;
use std::time::Instant;

use network::protocol::{Request, Response};

use super::{VALUE_LEN, decode_response, encode_request};

pub(super) fn run(addr: SocketAddr, num_clients: usize) {
    // ========== Phase 1: warmup ==========
    {
        println!("[phase 1] warmup: {num_clients} clients × 200 put each ...");
        let barrier = Arc::new(std::sync::Barrier::new(num_clients));
        let total = Arc::new(AtomicU64::new(0));
        let s = Instant::now();
        let handles: Vec<_> = (0..num_clients)
            .map(|tid| {
                let barrier = barrier.clone();
                let total = total.clone();
                thread::Builder::new()
                    .name(format!("client-{tid}"))
                    .stack_size(4 * 1024 * 1024)
                    .spawn(move || {
                        barrier.wait();
                        let mut stream = TcpStream::connect(addr).expect("connect");
                        stream.set_nodelay(true).ok();
                        let mut buf = [0u8; 4096];
                        for i in 0..200u64 {
                            let key = format!("warmup_t{tid}_{i:06}");
                            let v = vec![(i & 0xFF) as u8; VALUE_LEN];
                            let req = encode_request(
                                0,
                                &Request::Put {
                                    key: key.into_bytes(),
                                    value: v,
                                },
                            );
                            stream.write_all(&req).ok();
                            stream.flush().ok();
                            let n = stream.read(&mut buf).ok().unwrap_or(0);
                            if n > 0
                                && let Ok((_, Response::PutOk)) = decode_response(&buf[..n])
                            {
                                total.fetch_add(1, Ordering::Relaxed);
                            }
                        }
                    })
                    .expect("spawn")
            })
            .collect();
        for h in handles {
            h.join().expect("join");
        }
        println!(
            "[phase 1] done in {:.3}s, ops: {}",
            s.elapsed().as_secs_f64(),
            total.load(Ordering::Relaxed)
        );
        println!();
    }
}
