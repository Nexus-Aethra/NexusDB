use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

mod common;

fn build_root() -> PathBuf {
    let profile = if cfg!(debug_assertions) {
        "debug"
    } else {
        "release"
    };
    let mut candidates = Vec::new();
    if let Some(target_dir) = std::env::var_os("CARGO_TARGET_DIR") {
        candidates.push(PathBuf::from(target_dir).join(profile));
    }
    candidates.push(
        Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("target")
            .join(profile),
    );
    for candidate in candidates {
        if candidate.join("build").is_dir() {
            return candidate;
        }
    }

    let executable = std::env::current_exe().expect("current test executable");
    let mut current = executable.parent();
    while let Some(dir) = current {
        if dir.join("build").is_dir() {
            return dir.to_path_buf();
        }
        current = dir.parent();
    }
    panic!(
        "cannot locate Cargo output directory from {}",
        executable.display()
    )
}

fn collect_proc_macros(dir: &Path, prefix: &str, extension: &str, output: &mut Vec<PathBuf>) {
    let entries = match fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(_) => return,
    };
    for entry in entries.filter_map(Result::ok) {
        let path = entry.path();
        if path.is_dir() {
            collect_proc_macros(&path, prefix, extension, output);
        } else if let Some(name) = path.file_name().and_then(|name| name.to_str())
            && name.starts_with(prefix)
            && name.ends_with(&format!(".{extension}"))
        {
            output.push(path);
        }
    }
}

fn proc_macro_path() -> PathBuf {
    let build_root = build_root();
    let prefix = if cfg!(windows) {
        "nexusdb_orm_derive-"
    } else {
        "libnexusdb_orm_derive-"
    };
    let extension = std::env::consts::DLL_EXTENSION;

    let mut candidates = Vec::new();
    collect_proc_macros(&build_root, prefix, extension, &mut candidates);
    candidates.sort_by_key(|path| fs::metadata(path).and_then(|meta| meta.modified()).ok());
    candidates.pop().unwrap_or_else(|| {
        panic!(
            "cannot locate {prefix}*.{extension} under {}",
            build_root.display()
        )
    })
}

fn compile_fixture(name: &str, source: &str) -> std::process::Output {
    let temp = common::temp_dir();
    let source_path = temp.path().join(format!("{name}.rs"));
    let output_path = temp.path().join(name);
    fs::write(&source_path, source).expect("write compile fixture");

    let deps = build_root().join("deps");
    let rustc = std::env::var_os("RUSTC").unwrap_or_else(|| "rustc".into());
    Command::new(rustc)
        .arg("--edition=2024")
        .arg("--crate-type=bin")
        .arg("--emit=link")
        .arg("--extern")
        .arg(format!(
            "nexusdb_orm_derive={}",
            proc_macro_path().display()
        ))
        .arg(format!("-Ldependency={}", deps.display()))
        .arg(&source_path)
        .arg("-o")
        .arg(&output_path)
        .output()
        .expect("run rustc for derive UI fixture")
}

fn assert_compile_fail(name: &str, source: &str, expected_text: &str) {
    let output = compile_fixture(name, source);
    assert!(
        !output.status.success(),
        "{name} unexpectedly compiled:\n{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr),
    );
    let stderr = String::from_utf8_lossy(&output.stderr).to_ascii_lowercase();
    assert!(
        !stderr.contains("defined multiple times") && !stderr.contains("cannot find attribute"),
        "{name} failed because the derive macro is not producing a valid expansion:\n{stderr}",
    );
    assert!(
        stderr.contains(expected_text),
        "{name} failed for an unexpected reason:\n{stderr}",
    );
}

#[test]
fn derive_model_requires_table() {
    assert_compile_fail(
        "missing_table",
        include_str!("../crates/orm_derive/tests/ui/missing_table.rs"),
        "table",
    );
}

#[test]
fn derive_model_rejects_duplicate_primary_keys() {
    assert_compile_fail(
        "duplicate_primary_key",
        include_str!("../crates/orm_derive/tests/ui/duplicate_primary_key.rs"),
        "primary",
    );
}

#[test]
fn derive_model_requires_primary_key() {
    assert_compile_fail(
        "missing_primary_key",
        include_str!("../crates/orm_derive/tests/ui/missing_primary_key.rs"),
        "primary",
    );
}

#[test]
fn derive_model_rejects_auto_increment_on_non_primary_key() {
    assert_compile_fail(
        "auto_increment_non_primary_key",
        include_str!("../crates/orm_derive/tests/ui/auto_increment_non_primary_key.rs"),
        "auto_increment",
    );
}
