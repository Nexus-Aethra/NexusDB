//! RESP vector command end-to-end tests.

use std::io::{Read, Write};
use std::net::TcpStream;
use std::sync::Arc;
use std::time::Duration;

use network::{KvLimits, NetworkServer, NetworkServerConfig, ProtocolKind};
use shard_manager::{RoutingConfig, ShardManager, ShardManagerOptions, set_active_routing};
use storage::{IoBackend, IoBackendConfig};

fn start_server() -> (NetworkServer, Arc<ShardManager>, tempfile::TempDir) {
    set_active_routing(RoutingConfig::affinity(2)).expect("affinity routing");
    let temp = tempfile::tempdir().unwrap();
    let manager = Arc::new(
        ShardManager::open(ShardManagerOptions {
            num_shards: 3,
            block_root: temp.path().to_path_buf(),
            create_if_missing: true,
            io_backend: IoBackend::StdFs,
            io_config: IoBackendConfig::default(),
            chunk_cache_size: 4,
            reply_bus_count: None,
            wal_mode: Default::default(),
            page_size: 16384,
        })
        .unwrap(),
    );
    manager.create_db("app").unwrap();
    manager.create_table("app", "kv").unwrap();
    let server = NetworkServer::start(NetworkServerConfig {
        listen_addr: "127.0.0.1:0".parse().unwrap(),
        shard_manager: manager.clone(),
        worker_count: 2,
        default_db: "app".into(),
        default_table: "kv".into(),
        inbox_capacity: 64,
        protocol: ProtocolKind::Resp,
        limits: KvLimits::default(),
        auth_password: None,
        worker_id_base: 0,
        sql_shared: network::new_sql_shared(),
        tls_config: None,
        shared_workers: None,
    })
    .unwrap();
    (server, manager, temp)
}

fn connect(server: &NetworkServer) -> TcpStream {
    let stream = TcpStream::connect(server.local_addr()).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    stream
        .set_write_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    stream.set_nodelay(true).unwrap();
    stream
}

fn cmd(args: &[&[u8]]) -> Vec<u8> {
    let mut out = format!("*{}\r\n", args.len()).into_bytes();
    for arg in args {
        out.extend_from_slice(format!("${}\r\n", arg.len()).as_bytes());
        out.extend_from_slice(arg);
        out.extend_from_slice(b"\r\n");
    }
    out
}

fn read_replies(stream: &mut TcpStream, count: usize) -> Vec<Vec<u8>> {
    let mut buf = Vec::new();
    let mut chunk = [0u8; 4096];
    loop {
        let replies = split_replies(&buf);
        if replies.len() >= count {
            return replies.into_iter().take(count).collect();
        }
        let got = stream.read(&mut chunk).unwrap();
        assert!(got > 0, "connection closed while waiting for replies");
        buf.extend_from_slice(&chunk[..got]);
    }
}

fn split_replies(buf: &[u8]) -> Vec<Vec<u8>> {
    let mut out = Vec::new();
    let mut pos = 0;
    while pos < buf.len() {
        let Some(len) = reply_len(&buf[pos..]) else {
            break;
        };
        out.push(buf[pos..pos + len].to_vec());
        pos += len;
    }
    out
}

fn reply_len(buf: &[u8]) -> Option<usize> {
    let line_end = find_crlf(buf)?;
    match buf[0] {
        b'+' | b'-' | b':' => Some(line_end + 2),
        b'$' => {
            let len: i64 = std::str::from_utf8(&buf[1..line_end]).ok()?.parse().ok()?;
            if len < 0 {
                Some(line_end + 2)
            } else {
                let total = line_end + 2 + len as usize + 2;
                (buf.len() >= total).then_some(total)
            }
        }
        b'*' => {
            let len: i64 = std::str::from_utf8(&buf[1..line_end]).ok()?.parse().ok()?;
            let mut pos = line_end + 2;
            for _ in 0..len.max(0) {
                pos += reply_len(&buf[pos..])?;
            }
            Some(pos)
        }
        _ => None,
    }
}

fn find_crlf(buf: &[u8]) -> Option<usize> {
    buf.windows(2).position(|window| window == b"\r\n")
}

#[test]
fn resp_vector_roundtrip_search_empty_and_delete() {
    let (server, manager, _temp) = start_server();
    let mut stream = connect(&server);

    stream
        .write_all(&cmd(&[
            b"PUTVEC",
            b"vec:docs:a",
            b"3",
            b"L2",
            b"model-a",
            b"v1",
            b"1",
            b"0",
            b"0",
        ]))
        .unwrap();
    assert_eq!(read_replies(&mut stream, 1)[0], b"+OK\r\n");

    stream.write_all(&cmd(&[b"GETVEC", b"vec:docs:a"])).unwrap();
    assert_eq!(
        read_replies(&mut stream, 1)[0],
        b"*7\r\n$1\r\n3\r\n$2\r\nL2\r\n$7\r\nmodel-a\r\n$2\r\nv1\r\n$1\r\n1\r\n$1\r\n0\r\n$1\r\n0\r\n".to_vec()
    );

    stream
        .write_all(&cmd(&[
            b"PUTVEC",
            b"vec:docs:b",
            b"3",
            b"L2",
            b"model-a",
            b"v1",
            b"0",
            b"1",
            b"0",
        ]))
        .unwrap();
    assert_eq!(read_replies(&mut stream, 1)[0], b"+OK\r\n");

    stream
        .write_all(&cmd(&[
            b"VECSEARCH",
            b"vec:docs:",
            b"3",
            b"L2",
            b"2",
            b"1",
            b"0",
            b"0",
        ]))
        .unwrap();
    assert_eq!(
        read_replies(&mut stream, 1)[0],
        b"*2\r\n*2\r\n$1\r\na\r\n$1\r\n0\r\n*2\r\n$1\r\nb\r\n$9\r\n1.4142135\r\n".to_vec()
    );

    stream
        .write_all(&cmd(&[
            b"VECSEARCH",
            b"vec:empty:",
            b"3",
            b"L2",
            b"2",
            b"1",
            b"0",
            b"0",
        ]))
        .unwrap();
    assert_eq!(read_replies(&mut stream, 1)[0], b"*0\r\n");

    stream.write_all(&cmd(&[b"DELVEC", b"vec:docs:a"])).unwrap();
    assert_eq!(read_replies(&mut stream, 1)[0], b":1\r\n");
    stream.write_all(&cmd(&[b"GETVEC", b"vec:docs:a"])).unwrap();
    assert_eq!(read_replies(&mut stream, 1)[0], b"$-1\r\n");
    stream.write_all(&cmd(&[b"DELVEC", b"vec:docs:a"])).unwrap();
    assert_eq!(read_replies(&mut stream, 1)[0], b":0\r\n");

    drop(stream);
    server.shutdown().unwrap();
    drop(manager);
}

#[test]
fn resp_vector_rejects_invalid_dimension_and_keys() {
    let (server, _manager, _temp) = start_server();
    let mut stream = connect(&server);

    stream
        .write_all(&cmd(&[
            b"PUTVEC",
            b"vec:docs:a",
            b"2",
            b"L2",
            b"m",
            b"v",
            b"1",
            b"0",
            b"0",
        ]))
        .unwrap();
    assert_eq!(read_replies(&mut stream, 1)[0], b"-ERR_INVALID_LENGTH\r\n");

    stream
        .write_all(&cmd(&[
            b"PUTVEC",
            b"vec:docs:a",
            b"0",
            b"L2",
            b"m",
            b"v",
            b"1",
        ]))
        .unwrap();
    assert_eq!(read_replies(&mut stream, 1)[0], b"-ERR_INVALID_DIM\r\n");

    stream
        .write_all(&cmd(&[b"VECSEARCH", b"vec:docs:", b"0", b"L2", b"1", b"1"]))
        .unwrap();
    assert_eq!(read_replies(&mut stream, 1)[0], b"-ERR_INVALID_DIM\r\n");

    stream
        .write_all(&cmd(&[b"PUTVEC", b"vec::a", b"1", b"L2", b"m", b"v", b"1"]))
        .unwrap();
    assert_eq!(read_replies(&mut stream, 1)[0], b"-ERR_EMPTY_SCOPE\r\n");

    stream
        .write_all(&cmd(&[
            b"VECSEARCH",
            b"vec:docs:a:",
            b"1",
            b"L2",
            b"1",
            b"1",
        ]))
        .unwrap();
    assert_eq!(
        read_replies(&mut stream, 1)[0],
        b"-ERR_VECSEARCH_SINGLE_SCOPE\r\n"
    );

    drop(stream);
    server.shutdown().unwrap();
}

#[test]
fn resp_async_search_blocks_later_pipeline_writes() {
    let (server, manager, _temp) = start_server();
    let mut stream = connect(&server);
    stream
        .write_all(&cmd(&[
            b"PUTVEC",
            b"vec:docs:a",
            b"2",
            b"L2",
            b"m",
            b"v",
            b"1",
            b"0",
        ]))
        .unwrap();
    assert_eq!(read_replies(&mut stream, 1)[0], b"+OK\r\n");

    let mut pipeline = cmd(&[b"VECSEARCH", b"vec:docs:", b"2", b"L2", b"2", b"1", b"0"]);
    pipeline.extend_from_slice(&cmd(&[
        b"PUTVEC",
        b"vec:docs:b",
        b"2",
        b"L2",
        b"m",
        b"v",
        b"0",
        b"1",
    ]));
    stream.write_all(&pipeline).unwrap();
    let replies = read_replies(&mut stream, 2);
    assert_eq!(replies[0], b"*1\r\n*2\r\n$1\r\na\r\n$1\r\n0\r\n".to_vec());
    assert_eq!(replies[1], b"+OK\r\n");

    drop(stream);
    server.shutdown().unwrap();
    drop(manager);
}

#[test]
fn resp_async_search_preserves_pipeline_reply_order() {
    let (server, manager, _temp) = start_server();
    let mut stream = connect(&server);
    for (key, values) in [
        (b"vec:docs:a".as_slice(), [1.0f32, 0.0]),
        (b"vec:docs:b".as_slice(), [0.0, 1.0]),
    ] {
        let mut request = vec![b"PUTVEC".as_slice(), key, b"2", b"L2", b"m", b"v"];
        let left = values[0].to_string();
        let right = values[1].to_string();
        request.push(left.as_bytes());
        request.push(right.as_bytes());
        stream.write_all(&cmd(&request)).unwrap();
        assert_eq!(read_replies(&mut stream, 1)[0], b"+OK\r\n");
    }

    let mut pipeline = cmd(&[b"VECSEARCH", b"vec:docs:", b"2", b"L2", b"2", b"1", b"0"]);
    pipeline.extend_from_slice(&cmd(&[b"GETVEC", b"vec:docs:a"]));
    stream.write_all(&pipeline).unwrap();
    let replies = read_replies(&mut stream, 2);
    assert_eq!(
        replies[0],
        b"*2\r\n*2\r\n$1\r\na\r\n$1\r\n0\r\n*2\r\n$1\r\nb\r\n$9\r\n1.4142135\r\n".to_vec()
    );
    assert_eq!(
        replies[1],
        b"*6\r\n$1\r\n2\r\n$2\r\nL2\r\n$1\r\nm\r\n$1\r\nv\r\n$1\r\n1\r\n$1\r\n0\r\n".to_vec()
    );

    drop(stream);
    server.shutdown().unwrap();
    drop(manager);
}

#[test]
fn resp_vector_scores_and_metric_schema_are_consistent() {
    let (server, manager, _temp) = start_server();
    let mut stream = connect(&server);

    stream
        .write_all(&cmd(&[
            b"PUTVEC",
            b"vec:docs:a",
            b"2",
            b"IP",
            b"m",
            b"v",
            b"2",
            b"0",
        ]))
        .unwrap();
    assert_eq!(read_replies(&mut stream, 1)[0], b"+OK\r\n");
    stream
        .write_all(&cmd(&[
            b"PUTVEC",
            b"vec:docs:b",
            b"2",
            b"IP",
            b"m",
            b"v",
            b"1",
            b"0",
        ]))
        .unwrap();
    assert_eq!(read_replies(&mut stream, 1)[0], b"+OK\r\n");
    stream
        .write_all(&cmd(&[
            b"VECSEARCH",
            b"vec:docs:",
            b"2",
            b"IP",
            b"2",
            b"1",
            b"0",
        ]))
        .unwrap();
    assert_eq!(
        read_replies(&mut stream, 1)[0],
        b"*2\r\n*2\r\n$1\r\na\r\n$1\r\n2\r\n*2\r\n$1\r\nb\r\n$1\r\n1\r\n".to_vec()
    );

    stream
        .write_all(&cmd(&[
            b"PUTVEC",
            b"vec:docs:c",
            b"2",
            b"COSINE",
            b"m",
            b"v",
            b"1",
            b"0",
        ]))
        .unwrap();
    assert_eq!(
        read_replies(&mut stream, 1)[0],
        b"-ERR_VECTOR_MISMATCH\r\n".to_vec()
    );

    drop(stream);
    server.shutdown().unwrap();
    drop(manager);
}

#[test]
fn resp_generic_get_still_rejects_legacy_tag_vec() {
    let (server, manager, _temp) = start_server();
    let legacy =
        network::value_codec::encode_value(network::value_codec::TAG_VEC, b"NXV1\x01\x00\x08\x00");
    manager
        .put("app", "kv", b"vec:legacy:old", &legacy, 0)
        .unwrap();
    let mut stream = connect(&server);

    stream
        .write_all(&cmd(&[b"GET", b"vec:legacy:old"]))
        .unwrap();
    assert_eq!(
        read_replies(&mut stream, 1)[0],
        b"-ERR vector value requires GETVEC\r\n".to_vec()
    );

    drop(stream);
    server.shutdown().unwrap();
    drop(manager);
}
