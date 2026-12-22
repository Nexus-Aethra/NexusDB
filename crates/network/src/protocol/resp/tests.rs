use super::super::DecodeOutcome;
use super::*;

fn decode_full(buf: &[u8]) -> (usize, RespCommand) {
    match RespCodec::new().decode_command(buf).unwrap() {
        DecodeOutcome::Complete { consumed, value } => (consumed, value),
        DecodeOutcome::NeedMore => panic!("expected complete frame"),
    }
}

#[test]
fn parse_set_get_del() {
    let (n, cmd) = decode_full(b"*3\r\n$3\r\nSET\r\n$2\r\nk1\r\n$5\r\nhello\r\n");
    assert_eq!(n, 32);
    // ⭐ SET 的 value 在 decode 时预置 1B type tag ([TAG_RAW][payload])
    let mut tagged = vec![crate::value_codec::TAG_RAW];
    tagged.extend_from_slice(b"hello");
    assert_eq!(
        cmd,
        RespCommand::Set {
            key: b"k1".to_vec(),
            value: tagged
        }
    );

    let (_, cmd) = decode_full(b"*2\r\n$3\r\nget\r\n$2\r\nk1\r\n");
    assert_eq!(
        cmd,
        RespCommand::Get {
            key: b"k1".to_vec()
        }
    );

    let (_, cmd) = decode_full(b"*3\r\n$3\r\nDEL\r\n$1\r\na\r\n$1\r\nb\r\n");
    assert_eq!(
        cmd,
        RespCommand::Del {
            keys: vec![b"a".to_vec(), b"b".to_vec()]
        }
    );
}

#[test]
fn parse_partial_frames_need_more() {
    let full = b"*3\r\n$3\r\nSET\r\n$2\r\nk1\r\n$5\r\nhello\r\n";
    let codec = RespCodec::new();
    for cut in 1..full.len() {
        match codec.decode_command(&full[..cut]) {
            Ok(DecodeOutcome::NeedMore) => {}
            other => panic!("cut={cut}: expected NeedMore, got {other:?}"),
        }
    }
}

#[test]
fn parse_pipeline_multiple_commands() {
    let buf = b"*1\r\n$4\r\nPING\r\n*2\r\n$4\r\nECHO\r\n$2\r\nhi\r\n";
    let codec = RespCodec::new();
    let (n1, c1) = match codec.decode_command(buf).unwrap() {
        DecodeOutcome::Complete { consumed, value } => (consumed, value),
        _ => panic!(),
    };
    assert_eq!(c1, RespCommand::Ping(None));
    let (_, c2) = match codec.decode_command(&buf[n1..]).unwrap() {
        DecodeOutcome::Complete { consumed, value } => (consumed, value),
        _ => panic!(),
    };
    assert_eq!(c2, RespCommand::Echo(b"hi".to_vec()));
}

#[test]
fn parse_auth_forms() {
    let (_, cmd) = decode_full(b"*2\r\n$4\r\nAUTH\r\n$6\r\nsecret\r\n");
    assert_eq!(
        cmd,
        RespCommand::Auth {
            user: None,
            pass: b"secret".to_vec()
        }
    );
    let (_, cmd) = decode_full(b"*3\r\n$4\r\nAUTH\r\n$7\r\ndefault\r\n$6\r\nsecret\r\n");
    assert_eq!(
        cmd,
        RespCommand::Auth {
            user: Some(b"default".to_vec()),
            pass: b"secret".to_vec()
        }
    );
}

#[test]
fn inline_command_rejected() {
    let err = RespCodec::new().decode_command(b"PING\r\n").unwrap_err();
    assert!(err.contains("expected '*'"), "{err}");
}

#[test]
fn invalid_bulk_len_rejected() {
    let err = RespCodec::new()
        .decode_command(b"*1\r\n$-5\r\n")
        .unwrap_err();
    assert!(err.contains("invalid bulk length"), "{err}");
}

#[test]
fn unknown_and_arity() {
    let (_, cmd) = decode_full(b"*1\r\n$5\r\nFLUSH\r\n");
    assert_eq!(cmd, RespCommand::Unknown("flush".into()));
    let (_, cmd) = decode_full(b"*2\r\n$3\r\nSET\r\n$1\r\nk\r\n");
    assert_eq!(cmd, RespCommand::WrongArity("set".into()));
}

#[test]
fn encode_replies() {
    let c = RespCodec::new();
    assert_eq!(c.encode_ok(), b"+OK\r\n");
    assert_eq!(c.encode_simple("PONG"), b"+PONG\r\n");
    assert_eq!(c.encode_bulk(b"abc"), b"$3\r\nabc\r\n");
    assert_eq!(c.encode_nil(), b"$-1\r\n");
    assert_eq!(c.encode_integer(2), b":2\r\n");
    assert_eq!(c.encode_error("boom"), b"-ERR boom\r\n");
    assert_eq!(
        c.encode_error("NOAUTH Authentication required."),
        b"-NOAUTH Authentication required.\r\n"
    );
    assert_eq!(c.encode_error("bad\r\nmsg"), b"-ERR bad  msg\r\n");
}
