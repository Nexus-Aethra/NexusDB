use super::*;

/// text vs prepared 服务端净差 (同环境同客户端, 剥离 Python 驱动开销).
/// `cargo test --release -p network --test sql_e2e -- --ignored bench_ --nocapture`
#[test]
#[ignore]
fn bench_text_vs_prepared() {
    let (server, mgr) = start_sql_server(None);
    let mut c = MyConn::handshake_login(&server, "");
    c.query("CREATE TABLE bp (id INT PRIMARY KEY, name TEXT NOT NULL, INDEX(name))");
    for i in 0..100 {
        c.query(&format!("INSERT INTO bp VALUES ({i}, 'n{}')", i % 10));
    }
    let n = 20000u32;
    // text
    let t0 = std::time::Instant::now();
    for i in 0..n {
        let r = c.query(&format!("SELECT name FROM bp WHERE id = {}", i % 100));
        assert!(matches!(r, QueryResult::Rows(_)));
    }
    let text = t0.elapsed();
    // prepared
    let (sid, _) = c.stmt_prepare("SELECT name FROM bp WHERE id = ?").unwrap();
    let t0 = std::time::Instant::now();
    for i in 0..n {
        let r = c.stmt_execute(sid, &[MyParam::I64((i % 100) as i64)]);
        assert!(matches!(r, QueryResult::Rows(_)));
    }
    let prep = t0.elapsed();
    println!(
        "text:     {:>7.0} qps ({:.1}us/op)",
        n as f64 / text.as_secs_f64(),
        text.as_micros() as f64 / n as f64
    );
    println!(
        "prepared: {:>7.0} qps ({:.1}us/op)  ratio {:.2}x",
        n as f64 / prep.as_secs_f64(),
        prep.as_micros() as f64 / n as f64,
        text.as_secs_f64() / prep.as_secs_f64()
    );
    drop(c);
    server.shutdown().unwrap();
    drop(mgr);
}

/// 并发饱和曲线: 1/2/4/8/16 连接 pk 点查 (单 worker 上限标定).
#[test]
#[ignore]
fn bench_concurrency_curve() {
    bench_concurrency_impl(1);
}

/// ⭐ ORM-B3: 4 worker 并发曲线 (对照单 worker).
#[test]
#[ignore]
fn bench_concurrency_curve_4w() {
    bench_concurrency_impl(4);
}

fn bench_concurrency_impl(workers: usize) {
    let (server, mgr) = start_sql_server_n(workers);
    let mut c = MyConn::handshake_login(&server, "");
    c.query("CREATE TABLE bc (id INT PRIMARY KEY, name TEXT NOT NULL)");
    for i in 0..100 {
        c.query(&format!("INSERT INTO bc VALUES ({i}, 'v')"));
    }
    drop(c);
    println!("--- {workers} worker(s) ---");
    for conns in [1usize, 2, 4, 8, 16] {
        let per = 40000 / conns;
        let t0 = std::time::Instant::now();
        let handles: Vec<_> = (0..conns)
            .map(|_| {
                let addr = server.local_addr();
                std::thread::spawn(move || {
                    let mut c = MyConn::connect_addr(addr);
                    c.login("");
                    for i in 0..per {
                        c.query(&format!("SELECT name FROM bc WHERE id = {}", i % 100));
                    }
                })
            })
            .collect();
        for h in handles {
            h.join().unwrap();
        }
        let el = t0.elapsed();
        println!(
            "{conns:>2} conns: {:>7.0} qps",
            (per * conns) as f64 / el.as_secs_f64()
        );
    }
    server.shutdown().unwrap();
    drop(mgr);
}

/// 2 worker: 连接轮询落不同 worker — CREATE(A) → INSERT 分散(A/B) →
/// 等值 SELECT 两侧完整 (进程级 bloom 无假阴性) + DROP/重建 epoch 失效.
#[test]
fn multi_worker_route_cache_consistency() {
    let (server, mgr) = start_sql_server_n(2);
    // c1/c2 轮询分配到 worker 0/1
    let mut c1 = MyConn::handshake_login(&server, "");
    let mut c2 = MyConn::handshake_login(&server, "");

    assert_eq!(
        c1.query("CREATE TABLE mw (id INT PRIMARY KEY, tag TEXT NOT NULL, INDEX(tag))"),
        QueryResult::Ok { affected: 0 }
    );
    // INSERT 分散两 worker (奇偶交替)
    for i in 0..30 {
        let c = if i % 2 == 0 { &mut c1 } else { &mut c2 };
        assert_eq!(
            c.query(&format!("INSERT INTO mw VALUES ({i}, 't{}')", i % 5)),
            QueryResult::Ok { affected: 1 },
            "insert {i}"
        );
    }
    // 等值完整性: 两 worker 各查全部 tag (若 bloom per-worker 必假阴性漏行)
    for tag in 0..5 {
        let q = format!("SELECT id FROM mw WHERE tag = 't{tag}'");
        assert_eq!(c1.ids(&q).len(), 6, "worker0 tag {tag}");
        assert_eq!(c2.ids(&q).len(), 6, "worker1 tag {tag}");
    }
    // miss 零任务短路两侧生效
    assert_eq!(
        c1.query("SELECT * FROM mw WHERE tag = 'ghost'"),
        QueryResult::Rows(vec![])
    );
    assert_eq!(
        c2.query("SELECT * FROM mw WHERE tag = 'ghost'"),
        QueryResult::Rows(vec![])
    );

    // DROP(经 c2/worker1) + 重建换 schema → c1(worker0) 的陈旧 schema 被
    // epoch 失效, 用新 schema 正确解码
    assert_eq!(c2.query("DROP TABLE mw"), QueryResult::Ok { affected: 0 });
    assert_eq!(
        c2.query(
            "CREATE TABLE mw (id INT PRIMARY KEY, tag TEXT NOT NULL, extra DOUBLE, INDEX(tag))"
        ),
        QueryResult::Ok { affected: 0 }
    );
    assert_eq!(
        c2.query("INSERT INTO mw VALUES (1, 'x', 9.5)"),
        QueryResult::Ok { affected: 1 }
    );
    // c1 若还用旧 2 列 schema 会解码错/列数错 — epoch 应已失效重拉
    assert_eq!(
        c1.query("SELECT extra FROM mw WHERE id = 1"),
        QueryResult::Rows(vec![vec![Some("9.5".into())]]),
        "worker0 epoch 失效后用新 schema"
    );
    assert_eq!(c1.ids("SELECT id FROM mw WHERE tag = 'x'"), vec!["1"]);

    drop(c1);
    drop(c2);
    server.shutdown().unwrap();
    drop(mgr);
}
