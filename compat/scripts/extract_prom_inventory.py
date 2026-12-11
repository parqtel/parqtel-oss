#!/usr/bin/env python3
"""Extract the Prometheus PromQL surface inventory for the pinned tag.

Reads the tag from compat/PROMETHEUS_VERSION, clones it (or uses --src),
and writes compat/research/prom-inventory.json. Counts are derived from the
parsed files; nothing is typed by hand.

Usage: extract_prom_inventory.py [--src DIR] [--out FILE] [--check]
  --check  exit 1 if the regenerated output differs from the committed file.
"""
import argparse
import json
import pathlib
import re
import subprocess
import sys
import tempfile

ROOT = pathlib.Path(__file__).resolve().parents[2]
VERSION_FILE = ROOT / "compat" / "PROMETHEUS_VERSION"
REPO = "https://github.com/prometheus/prometheus.git"


def clone(tag: str, dest: pathlib.Path) -> None:
    subprocess.run(
        ["git", "clone", "-q", "--depth", "1", "--branch", tag, REPO, str(dest)],
        check=True,
    )


def functions(src: str) -> list[dict]:
    body = src.split("var Functions = map[string]*Function{", 1)[1].split("\n}\n", 1)[0]
    out = []
    for name, block in re.findall(r'\n\t"([a-z_0-9]+)": \{(.*?)\n\t\},', body, re.S):
        args = re.search(r"ArgTypes:\s*\[\]ValueType\{([^}]*)\}", block)
        ret = re.search(r"ReturnType:\s*(\w+)", block)
        arg_list = [a.strip().replace("ValueType", "") for a in (args.group(1).split(",") if args and args.group(1).strip() else [])]
        out.append({
            "name": name,
            "experimental": "Experimental: true" in block,
            "args": arg_list,
            "return": ret.group(1).replace("ValueType", "") if ret else "",
        })
    return out


def keyword_sections(lex: str) -> dict[str, list[dict]]:
    kmap = re.search(r"var key = map\[string\]ItemType\{(.*?)\n\}", lex, re.S).group(1)
    sections: dict[str, list[dict]] = {}
    cur = None
    for line in kmap.split("\n"):
        c = re.match(r"\s*//\s*(.+?)\.?\s*$", line)
        if c:
            cur = c.group(1).strip().lower()
            sections.setdefault(cur, [])
            continue
        m = re.match(r'\s*"([^"]+)":\s*([A-Z_0-9]+),?', line)
        if m and cur:
            sections[cur].append({"token": m.group(1), "item": m.group(2)})
    return sections


def binary_operators(lex: str, grammar: str, keyword_ops: list[dict]) -> list[dict]:
    """Binary operators = tokens used as `expr TOK bin_modifier expr` in the grammar."""
    items = set(re.findall(r"expr\s+([A-Z_0-9]+)\s+bin_modifier\s+expr", grammar))
    table = re.search(r"var ItemTypeStr = map\[ItemType\]string\{(.*?)\n\}", lex, re.S).group(1)
    sym = {item: tok for item, tok in re.findall(r'(\w+):\s*"([^"]+)"', table)}
    word = {k["item"]: k["token"] for k in keyword_ops}
    out = []
    for item in sorted(items):
        tok = word.get(item) or sym.get(item)
        if tok is None:
            raise SystemExit(f"no token text for binary operator item {item}")
        out.append({"token": tok, "item": item})
    return out


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--src", help="existing prometheus checkout at the pinned tag")
    ap.add_argument("--out", default=str(ROOT / "compat/research/prom-inventory.json"))
    ap.add_argument("--check", action="store_true")
    args = ap.parse_args()

    tag = VERSION_FILE.read_text().strip()
    with tempfile.TemporaryDirectory() as tmp:
        src_dir = pathlib.Path(args.src) if args.src else pathlib.Path(tmp) / "prom"
        if not args.src:
            clone(tag, src_dir)
        fn = functions((src_dir / "promql/parser/functions.go").read_text())
        lex_text = (src_dir / "promql/parser/lex.go").read_text()
        sec = keyword_sections(lex_text)
        grammar_text = (src_dir / "promql/parser/generated_parser.y").read_text()
        bin_ops = binary_operators(lex_text, grammar_text, sec.get("operators", []))
        commit = subprocess.run(["git", "-C", str(src_dir), "rev-parse", "HEAD"],
                                check=True, capture_output=True, text=True).stdout.strip()

    kws = sec.get("keywords", [])
    inv = {
        "source": f"prometheus/prometheus@{tag} (commit {commit})",
        "generated_by": "compat/scripts/extract_prom_inventory.py",
        "counts": {
            "functions": len(fn),
            "experimental_functions": sum(f["experimental"] for f in fn),
            "aggregators": len(sec.get("aggregators", [])),
            "binary_operators": len(bin_ops),
            "keywords": len(kws),
            "preprocessors": len(sec.get("preprocessors", [])),
        },
        "functions": fn,
        "aggregators": sec.get("aggregators", []),
        "binary_operators": bin_ops,
        "keywords": kws,
        "preprocessors": sec.get("preprocessors", []),
    }
    text = json.dumps(inv, indent=2) + "\n"
    out = pathlib.Path(args.out)
    if args.check:
        if not out.exists() or out.read_text() != text:
            print(f"{out} is stale; regenerate", file=sys.stderr)
            return 1
        print("up to date")
        return 0
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(text)
    print(json.dumps(inv["counts"]))
    return 0


if __name__ == "__main__":
    sys.exit(main())
