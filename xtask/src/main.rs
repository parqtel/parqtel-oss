//! Repository code generators.
//!
//! `gen-functions` turns `crates/parqtel-query/src/lang/functions.yaml` into
//! `crates/parqtel-query/src/lang/generated.rs`. Pass `--check` to fail when the
//! committed output is stale instead of rewriting it.

use serde::Deserialize;
use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::process::ExitCode;

const REGISTRY: &str = "crates/parqtel-query/src/lang/functions.yaml";
const OUTPUT: &str = "crates/parqtel-query/src/lang/generated.rs";

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Registry {
    functions: Vec<Function>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Function {
    name: String,
    args: Vec<String>,
    #[serde(default)]
    variadic: i64,
    #[serde(default)]
    experimental: bool,
    prometheus: bool,
    modes: Vec<String>,
    owner: String,
    #[serde(default)]
    rollup: bool,
    #[serde(default)]
    min_args: Option<usize>,
}

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let (cmd, check) = match args.as_slice() {
        [cmd] => (cmd.as_str(), false),
        [cmd, flag] if flag == "--check" => (cmd.as_str(), true),
        _ => {
            eprintln!("usage: xtask gen-functions [--check]");
            return ExitCode::from(2);
        }
    };
    if cmd != "gen-functions" {
        eprintln!("unknown task {cmd:?}; usage: xtask gen-functions [--check]");
        return ExitCode::from(2);
    }
    match run_gen_functions(check) {
        Ok(()) => ExitCode::SUCCESS,
        Err(msg) => {
            eprintln!("xtask: {msg}");
            ExitCode::FAILURE
        }
    }
}

fn workspace_root() -> PathBuf {
    // `CARGO_MANIFEST_DIR` is `<root>/xtask` when run via `cargo run -p xtask`.
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap_or(Path::new("."))
        .to_path_buf()
}

fn run_gen_functions(check: bool) -> Result<(), String> {
    let root = workspace_root();
    let yaml_path = root.join(REGISTRY);
    let out_path = root.join(OUTPUT);
    let yaml = std::fs::read_to_string(&yaml_path)
        .map_err(|e| format!("read {}: {e}", yaml_path.display()))?;
    let reg: Registry =
        serde_yaml_ng::from_str(&yaml).map_err(|e| format!("parse {REGISTRY}: {e}"))?;
    let generated = format_rust(&render(&reg)?)?;
    if check {
        let committed = std::fs::read_to_string(&out_path).unwrap_or_default();
        if committed != generated {
            return Err(format!(
                "{OUTPUT} is stale; run `cargo run -p xtask -- gen-functions`"
            ));
        }
        return Ok(());
    }
    std::fs::write(&out_path, generated).map_err(|e| format!("write {}: {e}", out_path.display()))
}

/// Runs rustfmt over the generated source so `--check` compares formatted text.
fn format_rust(src: &str) -> Result<String, String> {
    use std::io::Write as _;
    let mut child = std::process::Command::new("rustfmt")
        .args(["--edition", "2021", "--emit", "stdout"])
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .spawn()
        .map_err(|e| format!("run rustfmt: {e}"))?;
    child
        .stdin
        .take()
        .ok_or("rustfmt stdin unavailable")?
        .write_all(src.as_bytes())
        .map_err(|e| format!("write rustfmt input: {e}"))?;
    let out = child
        .wait_with_output()
        .map_err(|e| format!("rustfmt: {e}"))?;
    if !out.status.success() {
        return Err(format!(
            "rustfmt failed: {}",
            String::from_utf8_lossy(&out.stderr)
        ));
    }
    String::from_utf8(out.stdout).map_err(|e| format!("rustfmt output: {e}"))
}

const VALID_ARGS: [&str; 4] = ["Vector", "Scalar", "Matrix", "String"];
const VALID_OWNERS: [&str; 2] = ["calls", "range_fn"];
const VALID_MODES: [&str; 2] = ["promql", "parql"];

/// Validates the registry and renders the Rust source. Errors name the function.
fn render(reg: &Registry) -> Result<String, String> {
    let mut seen = std::collections::BTreeSet::new();
    for f in &reg.functions {
        if !seen.insert(f.name.as_str()) {
            return Err(format!("duplicate function {:?}", f.name));
        }
        for a in &f.args {
            if !VALID_ARGS.contains(&a.as_str()) {
                return Err(format!("{}: unknown arg type {a:?}", f.name));
            }
        }
        if !VALID_OWNERS.contains(&f.owner.as_str()) {
            return Err(format!("{}: unknown owner {:?}", f.name, f.owner));
        }
        if f.modes.is_empty() {
            return Err(format!("{}: modes must not be empty", f.name));
        }
        for m in &f.modes {
            if !VALID_MODES.contains(&m.as_str()) {
                return Err(format!("{}: unknown mode {m:?}", f.name));
            }
        }
        if f.variadic < -1 {
            return Err(format!("{}: variadic must be -1 or >= 0", f.name));
        }
    }

    let mut out = String::new();
    out.push_str(
        "// @generated by `cargo run -p xtask -- gen-functions`. Do not edit.\n\
         // Source: crates/parqtel-query/src/lang/functions.yaml\n\n\
         use super::spec::{Arg, FunctionSpec, Mode, Owner};\n\n\
         /// Every function the registry knows, sorted by name.\n\
         pub static FUNCTIONS: &[FunctionSpec] = &[\n",
    );
    let mut sorted: Vec<&Function> = reg.functions.iter().collect();
    sorted.sort_by(|a, b| a.name.cmp(&b.name));
    for f in sorted {
        let args = f
            .args
            .iter()
            .map(|a| format!("Arg::{a}"))
            .collect::<Vec<_>>()
            .join(", ");
        let modes = f
            .modes
            .iter()
            .map(|m| format!("Mode::{}", if m == "promql" { "PromQl" } else { "ParQl" }))
            .collect::<Vec<_>>()
            .join(", ");
        let owner = if f.owner == "calls" {
            "Calls"
        } else {
            "RangeFn"
        };
        let min_args = match f.min_args {
            Some(n) => format!("Some({n})"),
            None => "None".to_string(),
        };
        let _ = writeln!(out, "    FunctionSpec {{");
        let _ = writeln!(out, "        name: {:?},", f.name);
        let _ = writeln!(out, "        args: &[{args}],");
        let _ = writeln!(out, "        variadic: {},", f.variadic);
        let _ = writeln!(out, "        experimental: {},", f.experimental);
        let _ = writeln!(out, "        prometheus: {},", f.prometheus);
        let _ = writeln!(out, "        modes: &[{modes}],");
        let _ = writeln!(out, "        owner: Owner::{owner},");
        let _ = writeln!(out, "        rollup: {},", f.rollup);
        let _ = writeln!(out, "        min_args: {min_args},");
        let _ = writeln!(out, "    }},");
    }
    out.push_str("];\n");
    Ok(out)
}
