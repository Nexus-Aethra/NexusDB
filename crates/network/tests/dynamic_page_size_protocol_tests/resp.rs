use super::*;

// ----- RESP -----

fn resp_command(args: &[&[u8]]) -> Vec<u8> {
    let mut out = format!("*{}\r\n", args.len()).into_bytes();
    for arg in args {
        out.extend_from_slice(format!("${}\r\n", arg.len()).as_bytes());
        out.extend_from_slice(arg);
        out.extend_from_slice(b"\r\n");
    }
    out
}

fn resp_line(stream: &mut TcpStream) -> Vec<u8> {
    let mut line = Vec::new();
    loop {
        let mut byte = [0u8; 1];
        stream.read_exact(&mut byte).expect("read RESP line");
        line.push(byte[0]);
        if line.ends_with(b"\r\n") {
            return line;
        }
        assert!(line.len() < 1024, "unterminated RESP line");
    }
}

fn resp_reply(stream: &mut TcpStream) -> Vec<u8> {
    let mut reply = resp_line(stream);
    if reply[0] == b'$' {
        let len = std::str::from_utf8(&reply[1..reply.len() - 2])
            .expect("bulk length")
            .parse::<i64>()
            .expect("bulk length integer");
        if len >= 0 {
            let mut payload = vec![0u8; len as usize + 2];
            stream.read_exact(&mut payload).expect("read bulk payload");
            reply.extend_from_slice(&payload);
        }
    }
    reply
}

#[test]
fn resp_select_set_get_uses_4k_database() {
    let harness = TestServer::start(ProtocolKind::Resp, 4_096, 100);
    let db_id = harness.mgr.db_view().id_of("app").expect("default db id");
    assert_db_page_size(&harness.mgr, "app", 4_096);

    let mut stream = connect(harness.addr());
    stream
        .write_all(&resp_command(&[b"SELECT", db_id.to_string().as_bytes()]))
        .expect("send SELECT");
    assert_eq!(resp_reply(&mut stream), b"+OK\r\n");

    stream
        .write_all(&resp_command(&[b"SET", b"dynamic-key", b"dynamic-value"]))
        .expect("send SET");
    assert_eq!(resp_reply(&mut stream), b"+OK\r\n");
    stream
        .write_all(&resp_command(&[b"GET", b"dynamic-key"]))
        .expect("send GET");
    assert_eq!(resp_reply(&mut stream), b"$13\r\ndynamic-value\r\n");
    assert!(
        has_segment_store(harness._tmp.path()),
        "RESP operations must create a segment store"
    );

    drop(stream);
    harness.shutdown();
}
