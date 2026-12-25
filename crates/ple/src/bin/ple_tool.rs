//! `ple_tool`: inspect safetensors/GGUF model files and pack PLE layers into `.ple`.

use std::collections::HashMap;
use std::path::Path;
use std::process::ExitCode;

use ple::import::{PackSpec, pack, parse_source};

fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("ple_tool: {err}");
            ExitCode::FAILURE
        }
    }
}

fn run() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let Some(cmd) = args.first().map(String::as_str) else {
        print_usage();
        return Err("missing command (expected inspect or pack)".into());
    };
    match cmd {
        "inspect" => inspect_cmd(&args[1..]),
        "pack" => pack_cmd(&args[1..]),
        "-h" | "--help" | "help" => {
            print_usage();
            Ok(())
        }
        other => {
            print_usage();
            Err(format!("unknown command {other:?}").into())
        }
    }
}

fn print_usage() {
    eprintln!(
        "usage:\n  ple_tool inspect <model-file> [--filter <substr>]\n  ple_tool pack --in <model-file> --out <file.ple> --pattern 'blk.{{layer}}.ple.weight' [--layers N] [--dim N] [--rows N] [--vocab N]"
    );
}

fn parse_args(args: &[String]) -> Result<(Vec<String>, HashMap<String, String>), String> {
    let mut positional = Vec::new();
    let mut flags = HashMap::new();
    let mut i = 0;
    while i < args.len() {
        let arg = &args[i];
        if let Some(rest) = arg.strip_prefix("--") {
            if let Some((key, value)) = rest.split_once('=') {
                flags.insert(key.to_string(), value.to_string());
                i += 1;
            } else {
                let Some(value) = args.get(i + 1) else {
                    return Err(format!("flag --{rest} requires a value"));
                };
                flags.insert(rest.to_string(), value.clone());
                i += 2;
            }
        } else {
            positional.push(arg.clone());
            i += 1;
        }
    }
    Ok((positional, flags))
}

fn inspect_cmd(args: &[String]) -> Result<(), Box<dyn std::error::Error>> {
    let (positional, flags) = parse_args(args)?;
    let path = positional.first().ok_or("inspect requires <model-file>")?;
    let filter = flags.get("filter").map(String::as_str);
    let source = parse_source(Path::new(path))?;
    println!("format: {}", source.format.as_str());
    println!("data_section_offset: {}", source.data_section_offset);
    println!("metadata: {} entries", source.metadata.len());
    for (key, value) in &source.metadata {
        println!("  {key} = {value}");
    }
    let matched: Vec<_> = source
        .tensors
        .iter()
        .filter(|t| filter.is_none_or(|f| t.name.contains(f)))
        .collect();
    println!(
        "tensors: {} total, {} shown",
        source.tensors.len(),
        matched.len()
    );
    for t in matched {
        println!(
            "  {}\tdtype={}\tdims={:?}\trows={:?}\tdim={:?}\tlayer_bytes={:?}\tbytes={:?}\toffset={}",
            t.name,
            t.dtype.label(),
            t.dims,
            t.rows,
            t.dim,
            t.layer_bytes,
            t.byte_len,
            t.data_offset
        );
    }
    Ok(())
}

fn pack_cmd(args: &[String]) -> Result<(), Box<dyn std::error::Error>> {
    let (positional, flags) = parse_args(args)?;
    if !positional.is_empty() {
        return Err("pack accepts flags only (use --in/--out)".into());
    }
    let input = flags.get("in").ok_or("pack requires --in <model-file>")?;
    let output = flags.get("out").ok_or("pack requires --out <file.ple>")?;
    let pattern = flags
        .get("pattern")
        .ok_or("pack requires --pattern with {layer}")?;
    let parse_u16 = |name: &str| -> Result<Option<u16>, Box<dyn std::error::Error>> {
        match flags.get(name) {
            Some(value) => Ok(Some(
                value
                    .parse::<u16>()
                    .map_err(|e| format!("invalid --{name} {value:?}: {e}"))?,
            )),
            None => Ok(None),
        }
    };
    let parse_u32 = |name: &str| -> Result<Option<u32>, Box<dyn std::error::Error>> {
        match flags.get(name) {
            Some(value) => Ok(Some(
                value
                    .parse::<u32>()
                    .map_err(|e| format!("invalid --{name} {value:?}: {e}"))?,
            )),
            None => Ok(None),
        }
    };
    let spec = PackSpec {
        pattern: pattern.clone(),
        layers: parse_u16("layers")?,
        dim: parse_u32("dim")?,
        rows: parse_u32("rows")?,
        vocab: parse_u32("vocab")?,
    };
    let summary = pack(Path::new(input), Path::new(output), &spec)?;
    println!(
        "packed {} -> {} ({})",
        input,
        output,
        summary.source_format.as_str()
    );
    println!("layers: {}", summary.header.layers);
    println!(
        "rows: {}  dim: {}  vocab: {}",
        summary.header.rows,
        summary.header.dim(),
        summary.header.vocab
    );
    println!(
        "layout: {:?}  layer_bytes: {}  stride: {}",
        summary.header.layout, summary.header.layer_bytes, summary.header.stride
    );
    println!(
        "file_len: {}  data_crc32c: {:#010x}",
        summary.file_len, summary.header.data_crc32c
    );
    println!("tensors: {}", summary.tensor_names.join(", "));
    Ok(())
}
