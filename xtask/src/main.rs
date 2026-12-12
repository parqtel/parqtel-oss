//! Repository code generators.
//!
//! `gen-functions` turns `crates/parqtel-query/src/lang/functions.yaml` into four outputs:
//!
//! - `crates/parqtel-query/src/lang/generated.rs`, the parser's function table;
//! - the query-builder catalog between the `@generated:bld-fns` markers in `crates/parqtel-server/src/ui.html`;
//! - the function reference between the `@generated:function-reference` markers in
//!   `docs/guides/query-functions.md`;
//! - the `PromQLFunction` enum between the `@generated:promql-functions` markers in `docs/api/openapi.yaml`.
//!
//! Pass `--check` to fail when any committed output is stale instead of rewriting it.

use serde::Deserialize;
use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::process::ExitCode;

const REGISTRY: &str = "crates/parqtel-query/src/lang/functions.yaml";
const OUTPUT: &str = "crates/parqtel-query/src/lang/generated.rs";
const UI_HTML: &str = "crates/parqtel-server/src/ui.html";
const DOCS_MD: &str = "docs/guides/query-functions.md";
const OPENAPI: &str = "docs/api/openapi.yaml";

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
    /// Required, so a new function must say whether the query builder offers it.
    ui: UiSpec,
}

/// `ui: false` keeps a function out of the query builder; a table describes its entry.
#[derive(Debug, Deserialize)]
#[serde(untagged)]
enum UiSpec {
    Off(bool),
    On(UiEntry),
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct UiEntry {
    order: u32,
    group: String,
    label: String,
    /// `[label, kind, default]` per builder input.
    #[serde(default)]
    args: Vec<(String, String, String)>,
    #[serde(default)]
    range_fn: bool,
    #[serde(default)]
    no_metric: bool,
    #[serde(default)]
    harg: Option<u32>,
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
    let mut outputs: Vec<(&str, String)> = vec![(OUTPUT, generated)];
    for (path, block, body) in [
        (UI_HTML, "bld-fns", render_ui(&reg)?),
        (DOCS_MD, "function-reference", render_docs(&reg)),
        (OPENAPI, "promql-functions", render_openapi(&reg)),
    ] {
        let current =
            std::fs::read_to_string(root.join(path)).map_err(|e| format!("read {path}: {e}"))?;
        outputs.push((path, splice(&current, block, &body, path)?));
    }
    let mut stale = Vec::new();
    for (path, text) in &outputs {
        let full = root.join(path);
        let committed = std::fs::read_to_string(&full).unwrap_or_default();
        if committed == *text {
            continue;
        }
        if check {
            stale.push(*path);
        } else {
            std::fs::write(&full, text).map_err(|e| format!("write {}: {e}", full.display()))?;
        }
    }
    if stale.is_empty() {
        Ok(())
    } else {
        Err(format!(
            "stale: {}; run `cargo run -p xtask -- gen-functions`",
            stale.join(", ")
        ))
    }
}

/// Replaces the lines between `@generated:<block> begin` and `@generated:<block> end` marker lines.
/// The marker lines stay; any text before and after them is untouched.
fn splice(text: &str, block: &str, body: &str, path: &str) -> Result<String, String> {
    let begin = format!("@generated:{block} begin");
    let end = format!("@generated:{block} end");
    let lines: Vec<&str> = text.split('\n').collect();
    let b = lines
        .iter()
        .position(|l| l.contains(&begin))
        .ok_or_else(|| format!("{path}: missing marker `{begin}`"))?;
    let e = lines
        .iter()
        .position(|l| l.contains(&end))
        .ok_or_else(|| format!("{path}: missing marker `{end}`"))?;
    if e <= b {
        return Err(format!("{path}: `{end}` comes before `{begin}`"));
    }
    let mut out: Vec<&str> = lines[..=b].to_vec();
    out.extend(body.trim_end_matches('\n').split('\n'));
    out.extend_from_slice(&lines[e..]);
    Ok(out.join("\n"))
}

fn js_str(s: &str) -> Result<String, String> {
    if s.contains(['\'', '\\', '\n']) {
        return Err(format!("ui text {s:?} needs escaping; keep it plain"));
    }
    Ok(format!("'{s}'"))
}

/// The query-builder catalog: one `{id, label, kind, args, ...}` line per function, grouped by `ui.group`.
fn render_ui(reg: &Registry) -> Result<String, String> {
    let mut entries: Vec<(&Function, &UiEntry)> = Vec::new();
    for f in &reg.functions {
        match &f.ui {
            UiSpec::Off(false) => {}
            UiSpec::Off(true) => {
                return Err(format!(
                    "{}: `ui: true` is not valid; give a table or `false`",
                    f.name
                ))
            }
            UiSpec::On(u) => entries.push((f, u)),
        }
    }
    entries.sort_by_key(|(f, u)| (u.order, f.name.as_str()));
    let mut out = String::new();
    let mut group: Option<&str> = None;
    for (f, u) in entries {
        if group != Some(u.group.as_str()) {
            let _ = writeln!(out, "  // {}", u.group);
            group = Some(u.group.as_str());
        }
        let args = u
            .args
            .iter()
            .map(|(l, k, d)| Ok(format!("[{},{},{}]", js_str(l)?, js_str(k)?, js_str(d)?)))
            .collect::<Result<Vec<_>, String>>()?
            .join(",");
        let mut line = format!(
            "  {{id:{},label:{},kind:'fn',args:[{args}]",
            js_str(&f.name)?,
            js_str(&u.label)?
        );
        if u.range_fn {
            line.push_str(",rangeFn:true");
        }
        if u.no_metric {
            line.push_str(",noMetric:true");
        }
        if let Some(h) = u.harg {
            let _ = write!(line, ",harg:{h}");
        }
        line.push_str("},");
        out.push_str(&line);
        out.push('\n');
    }
    Ok(out)
}

fn arg_kind(a: &str) -> &'static str {
    match a {
        "Vector" => "instant vector",
        "Scalar" => "scalar",
        "Matrix" => "range vector",
        _ => "string",
    }
}

/// A markdown table of every registry function: arguments, language modes, where it comes from, rollup.
fn render_docs(reg: &Registry) -> String {
    let mut fs: Vec<&Function> = reg.functions.iter().collect();
    fs.sort_by(|a, b| a.name.cmp(&b.name));
    let mut out =
        String::from("| Function | Arguments | Modes | Source | Rollup |\n|---|---|---|---|---|\n");
    for f in fs {
        let mut args = f
            .args
            .iter()
            .map(|a| arg_kind(a))
            .collect::<Vec<_>>()
            .join(", ");
        if args.is_empty() {
            args.push_str("none");
        }
        if f.variadic != 0 {
            args.push_str(", ...");
        }
        let source = match (f.prometheus, f.experimental) {
            (true, false) => "Prometheus",
            (true, true) => "Prometheus (experimental)",
            (false, _) => "ParQL only",
        };
        let _ = writeln!(
            out,
            "| `{}` | {args} | {} | {source} | {} |",
            f.name,
            f.modes.join(", "),
            if f.rollup { "yes" } else { "no" }
        );
    }
    out
}

/// The `PromQLFunction` schema: every registry function name, sorted, as a string enum.
fn render_openapi(reg: &Registry) -> String {
    let mut names: Vec<&str> = reg.functions.iter().map(|f| f.name.as_str()).collect();
    names.sort_unstable();
    let mut out = String::from(
        "    PromQLFunction:\n      type: string\n      description: >-\n        Every function the query engine knows, generated from the function registry\n        (crates/parqtel-query/src/lang/functions.yaml). Not every name is available in every\n        language mode or without the experimental-functions setting.\n      enum:\n",
    );
    for n in names {
        let _ = writeln!(out, "        - {n}");
    }
    out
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
