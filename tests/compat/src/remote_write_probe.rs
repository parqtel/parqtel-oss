//! Readback proof for non-finite samples through the real server: a remote-write body with a
//! finite sample, a stale marker, NaN and +Inf is posted to `/api/v1/write`, then queried back.
//! Runs only when `PARQTEL_COMPAT_BIN` names a built `parqtel` binary; otherwise it returns early.
#![cfg(test)]

use crate::loader::Server;
use anyhow::{Context, Result};
use serde_json::Value;
use std::path::PathBuf;

const T0: i64 = 1_767_225_600;

fn varint(mut v: u64, out: &mut Vec<u8>) {
    loop {
        let b = (v & 0x7f) as u8;
        v >>= 7;
        if v == 0 {
            out.push(b);
            return;
        }
        out.push(b | 0x80);
    }
}

fn field_len(tag: u8, payload: &[u8], out: &mut Vec<u8>) {
    out.push(tag);
    varint(payload.len() as u64, out);
    out.extend_from_slice(payload);
}

/// Encodes a prometheus `WriteRequest` with one series `nonfinite_probe` and four samples.
fn write_request() -> Vec<u8> {
    let stale = 0x7ff0_0000_0000_0002_u64;
    let samples = [
        (1.0_f64.to_bits(), T0 * 1000),
        (stale, T0 * 1000 + 1000),
        (f64::NAN.to_bits(), T0 * 1000 + 2000),
        (f64::INFINITY.to_bits(), T0 * 1000 + 3000),
    ];
    let mut series = Vec::new();
    // Label `__name__`: field 1 (name) and field 2 (value), each a length-delimited string.
    let mut label = Vec::new();
    field_len(0x0a, b"__name__", &mut label);
    field_len(0x12, b"nonfinite_probe", &mut label);
    field_len(0x0a, &label, &mut series);
    for (bits, ts) in samples {
        // Sample: field 1 double (wire type 1), field 2 int64 varint (wire type 0).
        let mut sample = Vec::new();
        sample.push(0x09);
        sample.extend_from_slice(&bits.to_le_bytes());
        sample.push(0x10);
        varint(ts as u64, &mut sample);
        field_len(0x12, &sample, &mut series);
    }
    let mut request = Vec::new();
    field_len(0x0a, &series, &mut request);
    request
}

/// Remote-write readback through the real server, with no `Content-Encoding` header (the handler
/// defaults to snappy). Pins the `+Inf` rendering (`ac8c9be`) and the stale-marker end-of-series
/// rule (`59a4114`, `6cd9bd3`) end to end. This is a manual check: `tests/compat` is not a workspace
/// member, so CI's `cargo test --workspace` never runs it. It needs `PARQTEL_COMPAT_BIN` set to a
/// built `parqtel`; without that variable the test returns early and checks nothing.
#[test]
fn nonfinite_and_stale_samples_read_back_through_real_server() -> Result<()> {
    let Some(bin) = std::env::var_os("PARQTEL_COMPAT_BIN") else {
        return Ok(());
    };
    let server = Server::start(&PathBuf::from(bin), true, true)?;
    let http = reqwest::blocking::Client::builder()
        .timeout(std::time::Duration::from_secs(30))
        .build()?;
    let body = snap::raw::Encoder::new().compress_vec(&write_request())?;
    let write = http
        .post(format!("{}/api/v1/write", server.base))
        .body(body)
        .send()?;
    let status = write.status();
    let text = write.text()?;
    anyhow::ensure!(status.is_success(), "write {status}: {text}");

    let query: Value = http
        .get(format!(
            "{}/api/v1/query_range?query=nonfinite_probe&start={T0}&end={}&step=1&lang=promql",
            server.base,
            T0 + 5
        ))
        .send()?
        .json()?;
    eprintln!("NONFINITE_READBACK {query}");
    let series = query["data"]["result"]
        .as_array()
        .context("no result array")?;
    anyhow::ensure!(series.len() == 1, "expected one series: {query}");
    // Prometheus: the sample at T0 is 1; the stale marker at T0+1 is not a point; the ordinary NaN
    // sample at T0+2 IS a point ("NaN"); +Inf renders as "+Inf". Exactly these points, in order.
    let want = serde_json::json!([
        [T0 as f64, "1"],
        [(T0 + 2) as f64, "NaN"],
        [(T0 + 3) as f64, "+Inf"],
        [(T0 + 4) as f64, "+Inf"],
        [(T0 + 5) as f64, "+Inf"],
    ]);
    let got = &series[0]["values"];
    anyhow::ensure!(
        got == &want,
        "points differ from Prometheus\n  got  {got}\n  want {want}"
    );
    Ok(())
}

/// A `Content-Encoding: snappy` write (what Prometheus sends) must be accepted. A path-scoped
/// middleware strips the header on `/api/v1/write` so the gzip-only decompression layer does not
/// refuse it; the remote-write handler then decodes snappy.
#[test]
fn snappy_content_encoding_write_is_accepted() -> Result<()> {
    let Some(bin) = std::env::var_os("PARQTEL_COMPAT_BIN") else {
        return Ok(());
    };
    let server = Server::start(&PathBuf::from(bin), true, true)?;
    let http = reqwest::blocking::Client::builder()
        .timeout(std::time::Duration::from_secs(30))
        .build()?;
    let body = snap::raw::Encoder::new().compress_vec(&write_request())?;
    let write = http
        .post(format!("{}/api/v1/write", server.base))
        .header("content-encoding", "snappy")
        .body(body)
        .send()?;
    anyhow::ensure!(write.status().is_success(), "write {}", write.status());
    Ok(())
}
