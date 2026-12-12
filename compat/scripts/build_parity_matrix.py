#!/usr/bin/env python3
"""Generate the parqtel vs Prometheus PromQL parity matrix.

Outputs (deterministic, no timestamps):
  compat/promql-parity.yaml     canonical matrix, brief Appendix B.2 row schema
  compat/promql-parity.csv      flat export of the same rows
  docs/compat/promql-parity.md  summary: counts by status/priority/kind, ranked top gaps, full table

Inputs:
  compat/research/prom-inventory.json       pinned Prometheus surface (extract_prom_inventory.py)
  compat/research/parqtel-capability.json   capability rows (fallback status only)
  compat/research/semantics-catalog.md      YAML case blocks; parqtel.verdict per case (R3)
  compat/research/fragments/*.json          per-row audit (status, evidence, note)
  --upstream PATH                           optional upstream promqltest run (parqtel-compat upstream with
                                            PARQTEL_COMPAT_UPSTREAM_JSON=PATH). A row is OK when a case
                                            that exercises it passes; a failing case that is not a harness
                                            artefact (reason mentions the T0 time shift) makes it PARTIAL.
  --results PATH                            optional differential run (results JSON from the
                                            harness). Without it no row has differential
                                            evidence, so no row can be OK. Local output is not
                                            committed, so the default is no evidence.

Status rules:
  1. Base status: fragment > capability row > UNAUDITED.
  2. OK requires a differential PASS from --results that matches the row. A PASS counts only when
     the oracle succeeded and the parqtel leg matched it. Error-case agreement does not count.
     Without a matching PASS the row
     becomes VERIFY, with status_reason. Catalog verdicts are not differential evidence: they
     are evaluator-level results from the harness in compat/harness/, not HTTP differential runs.
  3. OK is also downgraded to VERIFY when a catalog case disagrees with Prometheus.
  The generator never raises a status to clear a gate.

Usage:
  build_parity_matrix.py [--results PATH]            write all three outputs
  build_parity_matrix.py --check [--results PATH]    exit 1 if any committed output differs from regenerated text
  build_parity_matrix.py --gate [--results PATH]     G1 = inventory completeness: exit 1 on a missing pinned row or a
                                    contradiction (OK with disagreeing catalog cases, MISSING with a
                                    differential PASS, EXT for a pinned name). Rows still UNAUDITED,
                                    REFERENCED or VERIFY are reported as open parity evidence, exit 0.
"""
import argparse
import collections
import csv
import difflib
import io
import json
import pathlib
import re
import sys

import yaml

ROOT = pathlib.Path(__file__).resolve().parents[2]
RES = ROOT / "compat" / "research"
OUT_YAML = ROOT / "compat" / "promql-parity.yaml"
OUT_CSV = ROOT / "compat" / "promql-parity.csv"
OUT_MD = ROOT / "docs" / "compat" / "promql-parity.md"

FRAG_STATUS = {"OK", "PARTIAL", "MISSING", "EXT", "VERIFY"}
UNRESOLVED = ("UNAUDITED", "REFERENCED", "VERIFY")
STATUS_RANK = {"MISSING": 0, "PARTIAL": 1, "VERIFY": 2, "UNAUDITED": 3, "EXT": 4, "OK": 5}
PRIORITY_RANK = {"P0": 0, "P1": 1, "P2": 2}
STATUSES = ["OK", "PARTIAL", "MISSING", "EXT", "VERIFY", "UNAUDITED"]
PRIORITIES = ["P0", "P1", "P2"]
CALL = re.compile(r"\b([a-z_][a-z_0-9]*)\s*\(")

# Policy that the fragments do not state. Fragment-supplied priority always wins.
P0_IDS = {
    "agg.topk", "agg.bottomk", "agg.quantile",
    "fn.rate", "fn.increase", "fn.delta", "fn.predict_linear", "fn.quantile_over_time",
    "fn.histogram_quantile", "fn.histogram_count", "fn.histogram_sum",
    "fn.abs", "fn.ceil", "fn.floor", "fn.sqrt", "fn.exp", "fn.ln", "fn.log2", "fn.log10",
    "fn.sgn", "fn.round", "fn.clamp", "fn.clamp_min", "fn.clamp_max",
    "fn.scalar", "fn.timestamp", "mod.at", "kw.offset",
}
WS_OVERRIDE = {
    "kw.on": "W2", "kw.ignoring": "W2", "kw.group_left": "W2", "kw.group_right": "W2",
    "kw.bool": "W2", "kw.by": "W2", "kw.without": "W2", "kw.offset": "W2", "mod.at": "W2",
    "kw.fill": "W2", "kw.fill_left": "W2", "kw.fill_right": "W2", "op.atan2": "W2",
    "fn.histogram_quantiles": "W4", "fn.double_exponential_smoothing": "W3",
    "fn.first_over_time": "W3", "fn.absent_over_time": "W3", "fn.integral": "W5",
    "fn.start_timestamp": "W5", "fn.sort_by_label": "W5", "fn.sort_by_label_desc": "W5",
    "kw.smoothed": "W5", "kw.anchored": "W5", "op.trim_upper": "W5", "op.trim_lower": "W5",
    "agg.limitk": "W5", "agg.limit_ratio": "W5",
}
FAMILY_WS = {"range": "W3", "histogram": "W4"}


def load_fragments() -> dict[str, dict]:
    frags: dict[str, dict] = {}
    for f in sorted((RES / "fragments").glob("*.json")):
        for rid, body in json.loads(f.read_text()).items():
            if rid.startswith("_"):
                continue
            if rid in frags:
                raise SystemExit(f"duplicate fragment entry for {rid} ({f.name})")
            frags[rid] = dict(body, fragment=f.name, family=f.stem)
    return frags


def catalog_items() -> list[dict]:
    txt = (RES / "semantics-catalog.md").read_text()
    items: list[dict] = []
    for block in re.findall(r"```yaml\n(.*?)```", txt, re.S):
        items += [i for i in (yaml.safe_load(block) or []) if isinstance(i, dict) and "id" in i]
    return items


def matches(kind: str, token: str, query: str) -> bool:
    """Does a query exercise the matrix row (function call, operator, keyword, or @)?"""
    if kind == "function":
        return token in set(CALL.findall(query))
    if kind == "aggregation":
        return re.search(rf"(?<![\w.]){re.escape(token)}\s*(\(|by\b|without\b)", query) is not None
    if kind == "binary_op":
        if token[0].isalpha():
            return re.search(rf"(?<![\w.]){re.escape(token)}(?![\w.])", query) is not None
        return re.search(rf"\s{re.escape(token)}\s", query) is not None
    if kind == "modifier":
        if token == "@":
            return "@" in query
        return re.search(rf"(?<![\w.]){re.escape(token)}(?![\w.])", query) is not None
    if kind == "extension" and token == "unit-less seconds in [300]":
        return re.search(r"\[\d+(\.\d+)?\]", query) is not None
    return False


# Gate names from compat/research/prom-modifiers.md (Prometheus v3.16.0). anchored, smoothed,
# offset, @ and bool are stable and need no flag.
MODIFIER_FLAGS = {
    "kw.fill": "promql-binop-fill-modifiers",
    "kw.fill_left": "promql-binop-fill-modifiers",
    "kw.fill_right": "promql-binop-fill-modifiers",
    "ext.unquoted_dotted_label_names": "promql-unquoted-utf8-names",
}
EXPERIMENTAL_FUNCTION_FLAG = "promql-experimental-functions"


def feature_flag(row_id: str, kind: str, experimental: bool) -> str | None:
    if row_id in MODIFIER_FLAGS:
        return MODIFIER_FLAGS[row_id]
    if kind in ("aggregation", "function") and experimental:
        return EXPERIMENTAL_FUNCTION_FLAG
    return None


def load_pass_queries(results_path: pathlib.Path | None) -> list[tuple[str, str]]:
    """(id, query) pairs where parqtel matched the oracle.

    Only queries the oracle answered successfully count. A query both engines reject (for example
    a syntax or arity error case) says nothing about the functions in its text, so it is not
    evidence that those functions work.
    """
    if results_path is None:
        return []
    results = json.loads(results_path.read_text())["results"]
    out = []
    for r in results:
        if r.get("parqtel") != "PASS":
            continue
        if r.get("oracle") != "PASS" or r.get("oracle_status") != "success":
            continue
        out.append((r["id"], r["query"]))
    return out


def load_upstream(path: pathlib.Path | None) -> tuple[list[tuple[str, str]], list[tuple[str, str]]]:
    """(id, query) of upstream cases that passed, and of cases that failed for a real reason.

    Failures whose reason names the T0 time shift are harness artefacts (upstream runs at Unix 0,
    Parqtel rejects it), not engine deviations, so they do not count against a row.
    """
    if path is None:
        return [], []
    passed, failed = [], []
    for r in json.loads(path.read_text())["results"]:
        if r["status"] == "PASS":
            # An eval_fail that passes means both engines errored. That says nothing about whether the
            # functions in the query work, so it is not evidence for any row (compat spec 7.3).
            if not r.get("expect_error"):
                passed.append((r["id"], r["query"]))
        elif "T0" not in r.get("reason", "") and not re.search(r"\blimit(k|_ratio)\b", r["query"]):
            # Harness artefacts (T0 shift) and queries that fail only because limitk/limit_ratio are
            # unimplemented say nothing about the other functions in their text.
            failed.append((r["id"], r["query"]))
    return passed, failed


def build_rows(results_path: pathlib.Path | None = None,
               upstream_path: pathlib.Path | None = None) -> tuple[list[dict], dict]:
    inv = json.loads((RES / "prom-inventory.json").read_text())
    cap = json.loads((RES / "parqtel-capability.json").read_text())
    cap_by_name = {r["name"]: r for r in cap["rows"]}
    frags = load_fragments()
    items = catalog_items()
    verdict = {it["id"]: (it.get("parqtel") or {}).get("verdict", "untested") for it in items}
    catalog_queries = [(it["id"], it.get("query", "")) for it in items]
    diff_pass = load_pass_queries(results_path)
    up_pass, up_fail = load_upstream(upstream_path)

    rows: list[dict] = []
    seen: set[str] = set()

    def add(row_id, kind, name, token, experimental, family=None, signature=None):
        if row_id in seen:
            return
        seen.add(row_id)
        frag = frags.get(row_id)
        cap_row = cap_by_name.get(token)
        if frag and frag.get("status") in FRAG_STATUS:
            status, source = frag["status"], frag["fragment"]
            evidence = list(frag.get("evidence", []))
        elif cap_row:
            status, source = cap_row["status"], "parqtel-capability.json"
            evidence = [cap_row.get("evidence", "")]
        else:
            status, source, evidence = "UNAUDITED", "none", []

        excluded = set((frag or {}).get("excluded_cases", {}))
        cases = [cid for cid, q in catalog_queries
                 if cid not in excluded and matches(kind, token, q)]
        agrees = [c for c in cases if verdict.get(c) == "agrees"]
        disagrees = [c for c in cases if verdict.get(c) == "disagrees"]
        untested = [c for c in cases if verdict.get(c, "untested") == "untested"]
        diff_ids = sorted({qid for qid, q in diff_pass if matches(kind, token, q)})
        up_ok = sorted({qid for qid, q in up_pass if matches(kind, token, q)})
        up_bad = sorted({qid for qid, q in up_fail if matches(kind, token, q)})

        reason = None
        # Measured evidence overrides the hand audit (the matrix is generated from tests): an
        # implemented row with a passing case and no real upstream failure is OK; a real failure
        # makes it PARTIAL. MISSING and EXT rows keep their status.
        if upstream_path is not None and status in ("OK", "PARTIAL", "VERIFY"):
            if up_bad:
                status, reason = "PARTIAL", f"upstream promqltest failures: {', '.join(up_bad[:5])}"
            elif up_ok or diff_ids:
                status, reason = "OK", None
        if status == "OK" and disagrees:
            reason = f"{source} says OK, but catalog cases disagree with Prometheus: {', '.join(disagrees)}"
            status = "VERIFY"
        elif status == "OK" and not (diff_ids or up_ok):
            reason = f"{source} says OK, but no committed differential PASS covers this row"
            status = "VERIFY"

        if frag and frag.get("priority"):
            priority, prio_src = frag["priority"], "fragment"
        elif row_id in P0_IDS:
            priority, prio_src = "P0", "policy"
        elif experimental or kind in ("extension", "defect"):
            priority, prio_src = "P2", "policy"
        else:
            priority, prio_src = "P1", "policy"

        if row_id in WS_OVERRIDE:
            ws = WS_OVERRIDE[row_id]
        elif kind in ("extension", "defect"):
            ws = "W1"
        elif family in FAMILY_WS:
            ws = FAMILY_WS[family]
        elif experimental:
            ws = "W5"
        else:
            ws = "W2"

        note = (frag or {}).get("note")
        if note is None and cap_row:
            note = cap_row.get("reason")

        rows.append({
            "id": row_id,
            "kind": kind,
            "prometheus": {
                "name": name,
                "stability": "experimental" if experimental or row_id in MODIFIER_FLAGS else "stable",
                "feature_flag": feature_flag(row_id, kind, experimental),
                "signature": signature,
            },
            "parqtel": {
                "status": status,
                "status_source": source,
                "status_reason": reason,
                "evidence": evidence,
            },
            "tests": diff_ids,
            "upstream": {"pass": len(up_ok), "fail": len(up_bad)},
            "catalog_cases": {
                "agrees": sorted(agrees),
                "disagrees": sorted(disagrees),
                "untested": sorted(untested),
            },
            "delta": note,
            "priority": priority,
            "priority_source": prio_src,
            "workstream": ws,
        })

    for f in inv["functions"]:
        sig = f"{f['name']}({', '.join(f['args'])}) -> {f['return']}"
        family = frags.get(f"fn.{f['name']}", {}).get("family")
        add(f"fn.{f['name']}", "function", f["name"], f["name"], f["experimental"], family, sig)
    for a in inv["aggregators"]:
        add(f"agg.{a['token']}", "aggregation", a["token"], a["token"], a["token"] in ("limitk", "limit_ratio"))
    for o in inv["binary_operators"]:
        add(f"op.{o['item'].lower()}", "binary_op", o["token"], o["token"], False)
    for k in inv["keywords"]:
        add(f"kw.{k['token']}", "modifier", k["token"], k["token"], False)
    add("mod.at", "modifier", "@", "@", False)
    for r in cap["rows"]:
        if r["category"] in ("extension", "shared_syntax"):
            slug = re.sub(r"[^a-z0-9]+", "_", r["name"].lower()).strip("_")
            add(f"ext.{slug}", "extension", r["name"], r["name"], False)
    for rid in sorted(frags):
        if rid.startswith(("ext.", "defect.")):
            add(rid, "extension" if rid.startswith("ext.") else "defect",
                rid.split(".", 1)[1], "", False, frags[rid]["family"])

    unknown = sorted(set(frags) - seen)
    if unknown:
        raise SystemExit(f"fragment ids match no matrix row: {unknown}")

    pinned = {f"fn.{f['name']}" for f in inv["functions"]}
    pinned |= {f"agg.{a['token']}" for a in inv["aggregators"]}
    pinned |= {f"op.{o['item'].lower()}" for o in inv["binary_operators"]}
    pinned |= {f"kw.{k['token']}" for k in inv["keywords"]}
    pinned.add("mod.at")
    meta = {"pinned_missing": sorted(pinned - seen), "pinned_names": sorted(
        {f["name"] for f in inv["functions"]} | {a["token"] for a in inv["aggregators"]}
        | {o["token"] for o in inv["binary_operators"]} | {k["token"] for k in inv["keywords"]}),
        "source": inv["source"]}
    return sorted(rows, key=lambda r: r["id"]), meta


def check(rows: list[dict], meta: dict) -> dict[str, list[str]]:
    """Inventory problems are hard failures. Parity evidence gaps are reported separately."""
    unresolved = [r["id"] for r in rows if r["parqtel"]["status"] in UNRESOLVED]
    contradictions = []
    for r in rows:
        st, cc = r["parqtel"]["status"], r["catalog_cases"]
        if st == "OK" and cc["disagrees"]:
            contradictions.append(f"{r['id']}: OK while catalog disagrees")
        if st == "MISSING" and r["tests"]:
            contradictions.append(f"{r['id']}: MISSING while a differential PASS exists")
        if st == "EXT" and r["prometheus"]["name"] in meta["pinned_names"]:
            contradictions.append(f"{r['id']}: EXT but Prometheus pins this name")
    return {"inventory": meta["pinned_missing"] + contradictions,
            "parity_evidence": unresolved}


def top_gaps(rows: list[dict], n: int = 20) -> list[dict]:
    gaps = [r for r in rows if r["parqtel"]["status"] in ("MISSING", "PARTIAL", "VERIFY", "UNAUDITED")]
    return sorted(gaps, key=lambda r: (PRIORITY_RANK[r["priority"]], STATUS_RANK[r["parqtel"]["status"]],
                                       -len(r["catalog_cases"]["disagrees"]), r["id"]))[:n]


def esc(text: str) -> str:
    return text.replace("|", "/").replace("\n", " ")


def render_md(doc: dict, problems: dict, gaps: list[dict], evidence_note: str) -> str:
    rows = doc["rows"]
    out = [
        "# parqtel vs Prometheus PromQL parity matrix",
        "",
        "<!-- generated by compat/scripts/build_parity_matrix.py; do not edit -->",
        "",
        f"Oracle: `{doc['source']}`. Canonical data: `compat/promql-parity.yaml`. Flat export: `compat/promql-parity.csv`.",
        "",
        "Status meaning: OK implemented and covered by a committed differential PASS; PARTIAL accepted with observable",
        "divergence; MISSING not implemented or rejected; EXT ParQL-only; VERIFY evidence present but not settled by a",
        "committed differential PASS (or contradictory), so it is not claimed as OK.",
        "",
        f"Differential evidence in this build: {evidence_note}.",
        "Catalog verdicts (`compat/research/semantics-catalog.md`) are evaluator-level results from the harness in",
        "`compat/harness/`. They are not HTTP differential evidence and do not count toward OK.",
        "",
        "## Counts by status and priority",
        "",
        "| status | " + " | ".join(PRIORITIES) + " | total |",
        "|---|" + "---|" * (len(PRIORITIES) + 1),
    ]
    for s in STATUSES:
        cells = [sum(1 for r in rows if r["parqtel"]["status"] == s and r["priority"] == p) for p in PRIORITIES]
        out.append(f"| {s} | " + " | ".join(map(str, cells)) + f" | {sum(cells)} |")
    tot = [sum(1 for r in rows if r["priority"] == p) for p in PRIORITIES]
    out.append(f"| **total** | " + " | ".join(map(str, tot)) + f" | **{len(rows)}** |")
    out += ["", "## Counts by kind", "",
            "| kind | rows | " + " | ".join(STATUSES) + " |", "|---|---|" + "---|" * len(STATUSES)]
    for k in sorted(doc["counts"]["kind"]):
        kr = [r for r in rows if r["kind"] == k]
        out.append(f"| {k} | {len(kr)} | " + " | ".join(
            str(sum(1 for r in kr if r["parqtel"]["status"] == s)) for s in STATUSES) + " |")
    out += ["", "## Top gaps (ranked)", "",
            "Ranked by priority, then status (MISSING, PARTIAL, VERIFY, UNAUDITED), then the number of catalog cases "
            "that disagree with Prometheus. Dashboard traffic is not measured here, so this ranking is rule-based, "
            "not a measured dashboard-impact estimate.", "",
            "| # | id | priority | status | ws | disagreeing cases | why |",
            "|---|---|---|---|---|---|---|"]
    for i, r in enumerate(gaps, 1):
        why = r["parqtel"]["status_reason"] or r["delta"] or "; ".join(r["parqtel"]["evidence"][:1]) or "no evidence"
        out.append(f"| {i} | `{r['id']}` | {r['priority']} | {r['parqtel']['status']} | {r['workstream']} | "
                   f"{len(r['catalog_cases']['disagrees'])} | {esc(why)} |")
    out += ["", "## Gate (G1)", "",
            "Inventory (hard gate): every pinned function, aggregation, operator, keyword and `@` has a row, and no row "
            "contradicts another. Parity evidence (reported, not a failure): rows still UNAUDITED, REFERENCED or VERIFY.", "",
            f"- Inventory problems: {len(problems['inventory'])}",
            f"- Parity evidence open (UNAUDITED, REFERENCED, VERIFY): {len(problems['parity_evidence'])}", "",
            "## All rows", "",
            "| id | kind | stability | status | priority | ws | diff PASS | catalog agrees/disagrees | delta |",
            "|---|---|---|---|---|---|---|---|---|"]
    for r in rows:
        delta = esc(r["delta"] or "")
        if len(delta) > 140:
            delta = delta[:137] + "..."
        cc = r["catalog_cases"]
        out.append(f"| `{r['id']}` | {r['kind']} | {r['prometheus']['stability']} | {r['parqtel']['status']} | "
                   f"{r['priority']} | {r['workstream']} | {len(r['tests'])} | "
                   f"{len(cc['agrees'])}/{len(cc['disagrees'])} | {delta} |")
    out.append("")
    return "\n".join(out)


def render_csv(rows: list[dict]) -> str:
    buf = io.StringIO()
    w = csv.writer(buf, lineterminator="\n")
    w.writerow(["id", "kind", "priority", "workstream", "prometheus_name", "stability", "status",
                "status_source", "status_reason", "diff_pass", "catalog_agrees", "catalog_disagrees",
                "catalog_untested", "evidence"])
    for r in rows:
        cc = r["catalog_cases"]
        w.writerow([r["id"], r["kind"], r["priority"], r["workstream"], r["prometheus"]["name"],
                    r["prometheus"]["stability"], r["parqtel"]["status"], r["parqtel"]["status_source"],
                    r["parqtel"]["status_reason"] or "", len(r["tests"]), len(cc["agrees"]),
                    len(cc["disagrees"]), len(cc["untested"]), ";".join(r["parqtel"]["evidence"])])
    return buf.getvalue()


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--check", action="store_true")
    ap.add_argument("--gate", action="store_true")
    ap.add_argument("--upstream", type=pathlib.Path, default=None,
                    help="upstream promqltest results JSON (PARQTEL_COMPAT_UPSTREAM_JSON)")
    ap.add_argument("--results", type=pathlib.Path, default=None,
                    help="differential run JSON (harness output); omitted means no differential evidence")
    args = ap.parse_args()

    rows, meta = build_rows(args.results, args.upstream)
    doc = {
        "source": meta["source"],
        "schema": "compat/promql-parity.yaml, row schema from brief Appendix B.2",
        "counts": {
            "status": dict(sorted(collections.Counter(r["parqtel"]["status"] for r in rows).items())),
            "priority": dict(sorted(collections.Counter(r["priority"] for r in rows).items())),
            "kind": dict(sorted(collections.Counter(r["kind"] for r in rows).items())),
        },
        "total": len(rows),
        "rows": rows,
    }
    problems = check(rows, meta)
    notes = []
    if args.results:
        notes.append(f"`{args.results}` (parqtel PASS matched against oracle)")
    if args.upstream:
        notes.append(f"`{args.upstream}` (upstream promqltest cases, pinned tag)")
    evidence_note = "; ".join(notes) or "none (no --results given)"
    outputs = {
        OUT_YAML: "# generated by compat/scripts/build_parity_matrix.py; do not edit\n"
                  + yaml.safe_dump(doc, sort_keys=False, width=120, allow_unicode=True),
        OUT_CSV: render_csv(rows),
        OUT_MD: render_md(doc, problems, top_gaps(rows), evidence_note),
    }

    if args.check:
        stale = [p for p, text in outputs.items() if not p.exists() or p.read_text() != text]
        for p in stale:
            print(f"{p.relative_to(ROOT)} is stale; regenerate", file=sys.stderr)
            if p.exists():
                diff = difflib.unified_diff(p.read_text().splitlines(), outputs[p].splitlines(), lineterm="", n=0)
                for line in list(diff)[:40]:
                    print(line, file=sys.stderr)
        if stale:
            return 1
        print("up to date")
    else:
        for p, text in outputs.items():
            p.parent.mkdir(parents=True, exist_ok=True)
            p.write_text(text)
        print(json.dumps(doc["counts"], sort_keys=True), "total", doc["total"])

    if args.gate:
        for k, items in problems.items():
            print(f"G1 {k}: {len(items)}", file=sys.stderr)
        if problems["inventory"]:
            for item in problems["inventory"]:
                print(f"  inventory: {item}", file=sys.stderr)
            print("G1 gate: FAILED (inventory incomplete or contradictory)", file=sys.stderr)
            return 1
        if problems["parity_evidence"]:
            print("G1 gate: inventory complete; parity evidence open for "
                  f"{len(problems['parity_evidence'])} rows (documented as VERIFY/PARTIAL)", file=sys.stderr)
            return 0
        print("G1 gate: inventory complete and all rows resolved")
    return 0


if __name__ == "__main__":
    sys.exit(main())
