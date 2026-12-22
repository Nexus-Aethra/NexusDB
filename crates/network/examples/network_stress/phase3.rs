use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::sync::{Arc, Mutex};
use std::thread;

use network::protocol::{Request, Response};

use super::{VALUE_LEN, decode_response, encode_request};

pub(super) fn run(addr: SocketAddr, num_clients: usize) -> Vec<Vec<u8>> {
    // ========== Phase 3: setup verify keys ==========
    let verify_keys = Arc::new(Mutex::new(Vec::<Vec<u8>>::with_capacity(num_clients * 100)));
    {
        println!("[phase 3] setup: {num_clients} clients × 100 put each ...");
        let barrier3 = Arc::new(std::sync::Barrier::new(num_clients));
        let handles: Vec<_> = (0..num_clients)
            .map(|tid| {
                let barrier = barrier3.clone();
                let verify_keys = verify_keys.clone();
                thread::Builder::new()
                    .name(format!("verify-client-{tid}"))
                    .stack_size(4 * 1024 * 1024)
                    .spawn(move || {
                        let mut stream = TcpStream::connect(addr).expect("connect");
                        stream.set_nodelay(true).ok();
                        barrier.wait();
                        let mut buf = [0u8; 4096];
                        let mut local = Vec::with_capacity(100);
                        for i in 0..100 {
                            let key = format!("v{tid}_{i:06}");
                            let v = vec![((tid * 100 + i) & 0xFF) as u8; VALUE_LEN];
                            let req = encode_request(
                                0,
                                &Request::Put {
                                    key: key.clone().into_bytes(),
                                    value: v,
                                },
                            );
                            stream.write_all(&req).ok();
                            stream.flush().ok();
                            let n = stream.read(&mut buf).unwrap_or(0);
                            if n > 0
                                && let Ok((_, Response::PutOk)) = decode_response(&buf[..n])
                            {
                                local.push(key.into_bytes());
                            }
                        }
                        verify_keys.lock().unwrap().extend(local);
                    })
                    .expect("spawn")
            })
            .collect();
        for h in handles {
            h.join().expect("join");
        }
        println!("[phase 3] setup done");
        println!();
    }
    verify_keys.lock().unwrap().clone()
}
