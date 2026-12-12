use parqtel_core::LabelSet;
use parqtel_query::ast::{shared_labels, EvalContext, SeriesData};
use parqtel_query::eval::Evaluator;
use serde_json::{json, Value};

fn num(v: &Value) -> f64 {
    match v {
        Value::Number(n) => n.as_f64().unwrap(),
        Value::String(s) => match s.as_str() {
            "NaN" => f64::NAN,
            "Inf" | "+Inf" => f64::INFINITY,
            "-Inf" => f64::NEG_INFINITY,
            o => o.parse().unwrap(),
        },
        _ => panic!("bad value"),
    }
}
fn ns(sec: f64) -> i64 { (sec * 1e9).round() as i64 }
fn fmt(v: f64) -> String { v.to_string() }

fn main() {
    let path = std::env::args().nth(1).unwrap();
    let cases: Vec<Value> = serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    let mut outs = vec![];
    for c in cases {
        let mut data = SeriesData::new();
        for s in c["series"].as_array().unwrap() {
            let mut kv: Vec<(String, String)> = vec![];
            for (k, v) in s["labels"].as_object().unwrap() { kv.push((k.clone(), v.as_str().unwrap().to_string())); }
            let ls = LabelSet::try_from_iter(kv).unwrap();
            let pts: Vec<(i64, f64)> = s["points"].as_array().unwrap().iter().map(|p| (ns(p[0].as_f64().unwrap()), num(&p[1]))).collect();
            data.entry(s["name"].as_str().unwrap().to_string()).or_default().push((shared_labels(ls), pts));
        }
        let q = c["query"].as_str().unwrap();
        let mut out = json!({"id": c["id"], "result": [], "error": Value::Null, "needs_ast": parqtel_query::needs_ast(c["query"].as_str().unwrap())});
        let expr = match parqtel_query::parser::parse_expr(q) { Ok(e) => e, Err(e) => { out["error"] = json!(format!("PARSE: {e}")); outs.push(out); continue; } };
        if c["mode"] == "legacy" {
            use parqtel_query::plan::AggregationOp as Op;
            let op = match c["op"].as_str().unwrap() { "rate" => Op::Rate, "irate" => Op::Irate, "increase" => Op::Increase, "avg" => Op::Avg, _ => Op::Delta };
            let pts: Vec<(i64, parqtel_core::MetricValue)> = c["series"][0]["points"].as_array().unwrap().iter().map(|p| (ns(p[0].as_f64().unwrap()), parqtel_core::MetricValue::Double(num(&p[1])))).collect();
            let r = parqtel_query::aggregation::downsample_plan(pts, ns(c["start"].as_f64().unwrap()), ns(c["end"].as_f64().unwrap()), ns(c["step"].as_f64().unwrap()), c["range"].as_f64().map(ns), op, None, None, None);
            let vals: Vec<Value> = r.iter().map(|x| json!([x.timestamp_ns as f64 / 1e9, fmt(x.value)])).collect();
            out["result"] = json!([{"metric": {}, "values": vals}]);
            outs.push(out);
            continue;
        }
        // Evaluator-internal marker labels (drop-name, fill origin) start with NUL; the executor strips
    // them before output, so the harness hides them too.
    let ev = Evaluator::new(&data);
        let mut res = vec![];
        let ctx = |ts: i64| EvalContext { ts_ns: ts, range_ns: 0, offset_ns: 0, subquery_step_ns: None };
        let mut err = None;
        if c["mode"] == "range" {
            let (s, e, st) = (ns(c["start"].as_f64().unwrap()), ns(c["end"].as_f64().unwrap()), ns(c["step"].as_f64().unwrap()));
            let mut map: std::collections::BTreeMap<String, (Value, Vec<Value>)> = Default::default();
            let r = ev.eval_steps_into(&expr, s, e, st, |ts, iv| {
                for (l, v) in &iv.series {
                    let m: serde_json::Map<String, Value> = l.iter().filter(|(k, _)| !k.starts_with('\u{0}')).map(|(k, v)| (k.to_string(), json!(v.to_string()))).collect();
                    let key = serde_json::to_string(&m).unwrap();
                    map.entry(key).or_insert((Value::Object(m), vec![])).1.push(json!([ts as f64 / 1e9, fmt(*v)]));
                }
                Ok(())
            });
            if let Err(e) = r { err = Some(e.to_string()); }
            for (_, (m, vals)) in map { res.push(json!({"metric": m, "values": vals})); }
        } else {
            let t = ns(c["at"].as_f64().unwrap());
            match ev.eval(&expr, ctx(t)) {
                Ok(iv) => for (l, v) in &iv.series {
                    let m: serde_json::Map<String, Value> = l.iter().filter(|(k, _)| !k.starts_with('\u{0}')).map(|(k, v)| (k.to_string(), json!(v.to_string()))).collect();
                    res.push(json!({"metric": m, "value": [t as f64 / 1e9, fmt(*v)]}));
                },
                Err(e) => err = Some(e.to_string()),
            }
        }
        out["result"] = json!(res);
        if let Some(e) = err { out["error"] = json!(e); }
        outs.push(out);
    }
    println!("{}", serde_json::to_string(&outs).unwrap());
}
