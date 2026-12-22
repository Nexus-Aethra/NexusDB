use super::wire::frame;
use super::*;
use storage::row::ColValue;
use storage::schema::ColType;

/// 取帧; 非 Frame 变体直接 panic (测试里表示"本该解析出一帧").
fn expect_frame<T>(p: FrameParse<T>) -> T {
    match p {
        FrameParse::Frame(t) => t,
        FrameParse::NeedMore => panic!("应当是完整帧, 却判定为 NeedMore"),
        FrameParse::Invalid(w) => panic!("应当是完整帧, 却判定为 Invalid: {w}"),
    }
}

#[test]
fn frame_roundtrip() {
    let f = frame(b'Q', b"SELECT 1\0");
    let (n, ty, payload) = expect_frame(read_frame(&f));
    assert_eq!((n, ty), (f.len(), b'Q'));
    assert_eq!(payload, b"SELECT 1\0");
    assert_eq!(
        read_frame(&f[..4]),
        FrameParse::NeedMore,
        "字节没收全 → NeedMore"
    );
}

#[test]
fn out_of_range_length_is_invalid_not_needmore() {
    // 长度字段 0 —— 非法. 若折叠成 NeedMore, 调用方会永远等一个永远凑不齐的帧.
    assert!(matches!(
        read_frame(&[b'Q', 0, 0, 0, 0]),
        FrameParse::Invalid(_)
    ));
    // 超上限 (1<<26) —— 同样非法
    let huge = 1u32 << 27;
    let mut buf = vec![b'Q'];
    buf.extend_from_slice(&huge.to_be_bytes());
    assert!(matches!(read_frame(&buf), FrameParse::Invalid(_)));

    // startup 侧同理
    let mut s = Vec::new();
    s.extend_from_slice(&3u32.to_be_bytes()); // len=3 < 4 最小值
    assert!(matches!(read_startup_frame(&s), FrameParse::Invalid(_)));
    let mut s = Vec::new();
    s.extend_from_slice(&(1u32 << 21).to_be_bytes()); // 超 1MiB 上限
    assert!(matches!(read_startup_frame(&s), FrameParse::Invalid(_)));
}

#[test]
fn startup_frame_roundtrip() {
    let mut p = 8u32.to_be_bytes().to_vec();
    p.extend_from_slice(&[1, 2, 3, 4]);
    let (n, payload) = expect_frame(read_startup_frame(&p));
    assert_eq!(n, 8);
    assert_eq!(payload, &[1, 2, 3, 4]);
    assert_eq!(read_startup_frame(&p[..6]), FrameParse::NeedMore);
}

#[test]
fn startup_parse() {
    let mut p = PROTOCOL_V3.to_be_bytes().to_vec();
    p.extend_from_slice(b"user\0alice\0database\0app\0\0");
    let (user, db) = parse_startup(&p).unwrap();
    assert_eq!(user, "alice");
    assert_eq!(db.as_deref(), Some("app"));
    // 无 database 参数
    let mut p = PROTOCOL_V3.to_be_bytes().to_vec();
    p.extend_from_slice(b"user\0bob\0\0");
    let (user, db) = parse_startup(&p).unwrap();
    assert_eq!(user, "bob");
    assert!(db.is_none());
    // 错误版本
    assert!(parse_startup(&1234u32.to_be_bytes()).is_err());
}

#[test]
fn result_set_structure() {
    let out = build_result_set(
        &[("id", ColType::I64), ("name", ColType::Str)],
        &[
            vec![ColValue::I64(7), ColValue::Bytes(b"x".to_vec())],
            vec![ColValue::I64(8), ColValue::Null],
        ],
    );
    // T / D / D / C 四帧
    let (n1, t1, _) = expect_frame(read_frame(&out));
    assert_eq!(t1, b'T');
    let (n2, t2, _) = expect_frame(read_frame(&out[n1..]));
    assert_eq!(t2, b'D');
    let (n3, t3, d2) = expect_frame(read_frame(&out[n1 + n2..]));
    assert_eq!(t3, b'D');
    // NULL 单元 = -1 长度
    assert_eq!(&d2[d2.len() - 4..], (-1i32).to_be_bytes().as_slice());
    let (_, t4, c) = expect_frame(read_frame(&out[n1 + n2 + n3..]));
    assert_eq!(t4, b'C');
    assert!(c.starts_with(b"SELECT 2"));
}

#[test]
fn error_and_ready() {
    let e = build_error("42601", "syntax error");
    let (_, ty, p) = expect_frame(read_frame(&e));
    assert_eq!(ty, b'E');
    assert!(p.windows(6).any(|w| w == b"C42601"));
    let ready = build_ready();
    let (_, ty, p) = expect_frame(read_frame(&ready));
    assert_eq!((ty, p), (b'Z', b"I".as_slice()));
}
