"""Filesystem layout for the parity harness. Every path is derived from this file or an env var.

Env overrides:
  HARNESS_OUT  scratch/output dir (default: <system temp>/parqtel-compat-harness)
  PROM_DIR     Prometheus checkout at v3.16.0 (default: <HARNESS_OUT>/prometheus, cloned on first run)
"""
import os
import tempfile

HARNESS = os.path.normpath(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))  # compat/harness
REPO = os.path.normpath(os.path.join(HARNESS, "..", ".."))  # repository root
PROM_TAG = "v3.16.0"
PROM_COMMIT = "e2e28adeee2c5883d000fc82aca6008cfbf7e96d"
PROM_REPO_URL = "https://github.com/prometheus/prometheus.git"
PARQTEL_CRATE = os.path.join(HARNESS, "parqtel")
PARQTEL_TARGET = os.path.join(os.environ.get("HARNESS_OUT", os.path.join(tempfile.gettempdir(), "parqtel-compat-harness")), "cargo-target")

OUT = os.environ.get("HARNESS_OUT") or os.path.join(tempfile.gettempdir(), "parqtel-compat-harness")
PROM_DIR = os.environ.get("PROM_DIR") or os.path.join(OUT, "prometheus")
