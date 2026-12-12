"""Run both engines on every case and write scratch JSON under HARNESS_OUT.

Usage (from anywhere):
  python3 compat/harness/cases/run.py
Env: HARNESS_OUT (output dir), PROM_DIR (Prometheus checkout at v3.16.0; cloned if missing).
"""
import json, os, shutil, subprocess, sys, glob

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
from paths import *  # noqa: E402
from cases import CASES  # noqa: E402

HIST = {"H": "{{count:4 sum:10 buckets:[1 2 1]}}", "H2": "{{count:8 sum:20 buckets:[2 4 2]}}"}


def lbl(l):
    return "{" + ",".join(f'{k}="{v}"' for k, v in sorted(l.items())) + "}" if l else ""


def load(c):
    steps = {s["step"] for s in c["series"]}
    assert len(steps) == 1, c["id"]
    out = [f"load {steps.pop()}s"]
    for s in c["series"]:
        vals = " ".join("_" if v is None else HIST.get(v, str(v)) for v in s["vals"])
        out.append(f"  {s['name']}{lbl(s['labels'])} {vals}")
    return "\n".join(out) + "\n"


def ensure_prom():
    """Use PROM_DIR if present; otherwise clone the pinned tag. Verifies the commit."""
    if not os.path.isdir(os.path.join(PROM_DIR, "promql")):
        os.makedirs(os.path.dirname(PROM_DIR), exist_ok=True)
        subprocess.run(["git", "clone", "--depth", "1", "--branch", PROM_TAG, PROM_REPO_URL, PROM_DIR], check=True)
    head = subprocess.run(["git", "-C", PROM_DIR, "rev-parse", "HEAD"], capture_output=True, text=True, check=True).stdout.strip()
    if head != PROM_COMMIT:
        sys.exit(f"PROM_DIR at {head}, expected {PROM_COMMIT} ({PROM_TAG}). Check out that tag or unset PROM_DIR.")
    scratch = os.path.join(PROM_DIR, "scratch")
    os.makedirs(scratch, exist_ok=True)
    for f in glob.glob(os.path.join(HARNESS, "prom", "*.go")):
        shutil.copy(f, scratch)


def main():
    os.makedirs(OUT, exist_ok=True)
    ensure_prom()
    prom, pq = [], []
    for c in CASES:
        d = dict(ID=c["id"], Load=load(c), Query=c["query"])
        if c["rng"]:
            d.update(Mode="range", Start=c["rng"][0], End=c["rng"][1], Step=c["rng"][2])
        else:
            d.update(Mode="instant", At=c["at"])
        prom.append(d)
        # Native histogram and stale-marker fixtures are not expressible in the Rust SeriesData path.
        hasneg = any(v == "stale" or v in HIST for s in c["series"] for v in s["vals"] if isinstance(v, str))
        if c["skip"] or hasneg:
            continue
        ser = []
        for s in c["series"]:
            pts = [[i * s["step"], v] for i, v in enumerate(s["vals"]) if v is not None]
            ser.append(dict(name=s["name"], labels=s["labels"], points=pts))
        e = dict(id=c["id"], query=c["query"], series=ser)
        if c.get("legacy"):
            e.update(mode="legacy", op=c["legacy"], range=(None if c["legacy"] == "avg" else 60),
                     start=c["rng"][0], end=c["rng"][1], step=c["rng"][2])
            pq.append(e)
            continue
        if c["rng"]:
            e.update(mode="range", start=c["rng"][0], end=c["rng"][1], step=c["rng"][2])
        else:
            e.update(mode="instant", at=c["at"])
        pq.append(e)
    prom_in, pq_in = os.path.join(OUT, "prom_in.json"), os.path.join(OUT, "pq_in.json")
    json.dump(prom, open(prom_in, "w"), indent=1)
    json.dump(pq, open(pq_in, "w"), indent=1)

    # Go oracle: Prometheus v3.16.0 with production engine options (PROM_MODE=prod, default).
    env = dict(os.environ, CASES_IN=prom_in, CASES_OUT=os.path.join(OUT, "prom_out.json"), PROM_MODE="prod")
    r = subprocess.run(["go", "test", "./scratch", "-run", "TestHarness$", "-count=1"], cwd=PROM_DIR, env=env,
                       capture_output=True, text=True)
    if r.returncode != 0:
        sys.exit("go oracle failed:\n" + r.stdout[-2000:] + r.stderr[-2000:])

    # Same cases with experimental PromQL functions enabled (mad_over_time is gated in v3.16.0).
    env_exp = dict(env, CASES_OUT=os.path.join(OUT, "prom_out_exp.json"), PROM_MODE="experimental")
    r = subprocess.run(["go", "test", "./scratch", "-run", "TestHarness$", "-count=1"], cwd=PROM_DIR, env=env_exp,
                       capture_output=True, text=True)
    if r.returncode != 0:
        sys.exit("go oracle (experimental) failed:\n" + r.stdout[-2000:] + r.stderr[-2000:])

    # Rust side: parqtel evaluator, built from the repository crates via relative path deps.
    r = subprocess.run(["cargo", "build", "--release", "--manifest-path", os.path.join(PARQTEL_CRATE, "Cargo.toml"),
                        "--target-dir", PARQTEL_TARGET], capture_output=True, text=True)
    if r.returncode != 0:
        sys.exit("cargo build failed:\n" + r.stderr[-3000:])
    r = subprocess.run([os.path.join(PARQTEL_TARGET, "release", "pq_harness"), pq_in], capture_output=True, text=True)
    if r.returncode != 0:
        sys.exit("pq_harness failed:\n" + r.stderr[-2000:])
    open(os.path.join(OUT, "pq_out.json"), "w").write(r.stdout)
    print(f"cases={len(CASES)} prom_cases={len(prom)} pq_cases={len(pq)}")
    print("prom_out:", os.path.join(OUT, "prom_out.json"))
    print("pq_out:  ", os.path.join(OUT, "pq_out.json"))


if __name__ == "__main__":
    main()
