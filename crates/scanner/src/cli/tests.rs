use clap::Parser;

use crate::output::OutputMode;

use super::*;

#[test]
fn parses_dbs_command() {
    let t = Top::try_parse_from(["nexusdb-scanner", "--dir", "E:/study", "dbs"]).unwrap();
    assert_eq!(t.globals.dir.to_string_lossy(), "E:/study");
    assert!(t.globals.tolerant);
    assert!(!t.globals.strict);
    assert_eq!(t.command.name(), "dbs");
}

#[test]
fn parses_header_command_with_vpid() {
    let t = Top::try_parse_from(["nexusdb-scanner", "--dir", "E:/study", "header", "5"]).unwrap();
    assert_eq!(t.command.name(), "header");
    match t.command {
        Command::Header { vpid, neighbors } => {
            assert_eq!(vpid, 5);
            assert!(!neighbors);
        }
        _ => panic!("wrong command"),
    }
}

#[test]
fn parses_vpid_command_with_raw_flag() {
    let t = Top::try_parse_from(["nexusdb-scanner", "--dir", "E:/study", "vpid", "5", "--raw"])
        .unwrap();
    match t.command {
        Command::Vpid { vpid, raw } => {
            assert_eq!(vpid, 5);
            assert!(raw);
        }
        _ => panic!("wrong command"),
    }
}

#[test]
fn strict_and_tolerant_cannot_coexist() {
    let r = Top::try_parse_from([
        "nexusdb-scanner",
        "--dir",
        "E:/study",
        "--strict",
        "--tolerant",
        "dbs",
    ]);
    assert!(r.is_err(), "--strict should conflict with --tolerant");
}

/// ⭐ 审计 P2 (2026-10-17): `--strict` 不再是空操作 flag — 闸门在 strict 下
/// 返回 Err (main → 退出码 2), tolerant (默认) 恒 Ok.
#[test]
fn strict_gate_only_fires_in_strict_mode() {
    let tol = Top::try_parse_from(["nexusdb-scanner", "--dir", "E:/study", "dbs"]).unwrap();
    assert!(
        tol.globals.strict_gate("bad page").is_ok(),
        "tolerant (默认) 不得因坏页失败"
    );
    let strict =
        Top::try_parse_from(["nexusdb-scanner", "--dir", "E:/study", "--strict", "dbs"]).unwrap();
    let err = strict
        .globals
        .strict_gate("vpid 1: BadMagic")
        .expect_err("strict 必须失败");
    assert!(
        err.to_string().contains("vpid 1: BadMagic"),
        "错误应带坏页详情: {err}"
    );
}

#[test]
fn json_flag_sets_output_mode() {
    let t = Top::try_parse_from(["nexusdb-scanner", "--dir", "E:/study", "--json", "dbs"]).unwrap();
    assert_eq!(t.globals.output_mode(), OutputMode::Json);
}

#[test]
fn parses_fix_mate_single_with_page_size() {
    let t = Top::try_parse_from([
        "nexusdb-scanner",
        "--dir",
        "E:/study",
        "fix-mate",
        "--vpid",
        "5",
        "--page-idx",
        "71",
        "--page-size",
        "8192",
    ])
    .unwrap();
    match t.command {
        Command::FixMate {
            vpid: Some(5),
            page_idx: Some(71),
            page_size: Some(8192),
            ..
        } => {}
        other => panic!("unexpected command: {other:?}"),
    }
}

#[test]
fn fix_mate_auto_conflicts_with_page_size() {
    let r = Top::try_parse_from([
        "nexusdb-scanner",
        "--dir",
        "E:/study",
        "fix-mate",
        "--auto",
        "--page-size",
        "4096",
    ]);
    assert!(r.is_err(), "--auto must conflict with --page-size");
}
