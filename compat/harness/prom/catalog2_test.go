package scratch

import (
	"testing"
	"time"

)

func TestCatalog2(t *testing.T) {
	eng := newEng(t)
	T0 := time.Unix(0, 0).UTC()
	at := func(s int) time.Time { return T0.Add(time.Duration(s) * time.Second) }
	cases := []cs{
		{id: "L1", load: "load 10s\n  m 1\n", q: "m", ts: at(300)},
		{id: "L1b", load: "load 10s\n  m 1\n", q: "m", ts: at(299)},
		{id: "L1c", load: "load 10s\n  m 1\n", q: "m", ts: at(301)},
		{id: "S1", load: "load 10s\n  m 1 _ stale 4\n", q: "m", ts: at(20)},
		{id: "S2", load: "load 10s\n  m 1 _ stale 4\n", q: "m", rng: true, start: at(0), end: at(40), step: 10 * time.Second},
		{id: "N5", load: "load 10s\n  x 1 NaN 3\n", q: "max(x)", ts: at(10)},
		{id: "N6", load: "load 10s\n  x NaN 1 3\n", q: "max(x)", ts: at(0)},
		{id: "N7", load: "load 10s\n  x 1 NaN\n", q: "max_over_time(x[60s])", ts: at(10)},
		{id: "N8", load: "load 10s\n  x 1 NaN\n", q: "sum(x)", ts: at(10)},
		{id: "N9", load: "load 10s\n  x 1 2\n", q: "x * -Inf", ts: at(0)},
		{id: "N10", load: "load 10s\n  x 0\n", q: "x / 0", ts: at(0)},
		{id: "R5", load: "load 10s\n  c 0 10 20 30\n", q: "rate(c[60s])", ts: at(45)},
		{id: "R6", load: "load 10s\n  c 0 10 20 30\n", q: "rate(c[60s])", rng: true, start: at(30), end: at(40), step: 10 * time.Second},
		{id: "E4", load: "load 10s\n  x 1\n", q: "absent(x)", ts: at(0)},
		{id: "E5", load: "load 10s\n  x 1\n", q: "absent(x{a=\"b\"} offset 0s)", ts: at(0)},
		{id: "E6", load: "load 10s\n  x 1\n", q: "absent_over_time(nothere[1m])", ts: at(0)},
		{id: "M5", load: "load 10s\n  a 1\n  b 2\n", q: "a + on() b", ts: at(0)},
		{id: "M6", load: "load 10s\n  a{k=\"1\"} 1\n  a{k=\"1\",x=\"y\"} 2\n  b{k=\"1\"} 3\n", q: "a + on(k) group_right b", ts: at(0)},
		{id: "NM7", load: "load 10s\n  up{job=\"x\"} 3\n", q: "label_replace(up, \"j\", \"$1\", \"job\", \"(.*)\")", ts: at(0)},
		{id: "NM8", load: "load 10s\n  up{job=\"x\"} 3\n", q: "up * 2", ts: at(0)},
		{id: "NM9", load: "load 10s\n  up{job=\"x\"} 3\n", q: "up > 1", ts: at(0)},
		{id: "NM10", load: "load 10s\n  up{job=\"x\"} 3\n", q: "up > bool 1", ts: at(0)},
		{id: "NM11", load: "load 10s\n  up{job=\"x\"} 3\n", q: "round(up)", ts: at(0)},
		{id: "NM12", load: "load 10s\n  up{job=\"x\"} 3\n", q: "count_over_time(up[60s])", ts: at(0)},
		{id: "NM13", load: "load 10s\n  up{job=\"x\"} 3\n", q: "sort(up)", ts: at(0)},
		{id: "NM14", load: "load 10s\n  up{job=\"x\"} 3\n", q: "delta(up[60s])", ts: at(0)},
		{id: "NM15", load: "load 10s\n  up{job=\"x\"} 3 4\n", q: "delta(up[60s])", ts: at(10)},
		{id: "NM16", load: "load 10s\n  up{job=\"x\"} 3 4\n", q: "deriv(up[60s])", ts: at(10)},
		{id: "NM17", load: "load 10s\n  up{job=\"x\"} 3 4\n", q: "changes(up[60s])", ts: at(10)},
		{id: "NM18", load: "load 10s\n  up{job=\"x\"} 3 4\n", q: "max_over_time(up[60s])", ts: at(10)},
		{id: "NM19", load: "load 10s\n  up{job=\"x\"} 3 4\n", q: "avg_over_time(up[60s])", ts: at(10)},
		{id: "NM20", load: "load 10s\n  up{job=\"x\"} 3 4\n", q: "quantile_over_time(0.5, up[60s])", ts: at(10)},
		{id: "NM21", load: "load 10s\n  up{job=\"x\"} 3 4\n", q: "predict_linear(up[60s], 10)", ts: at(10)},
		{id: "NM22", load: "load 10s\n  up{job=\"x\"} 3 4\n", q: "idelta(up[60s])", ts: at(10)},
		{id: "NM23", load: "load 10s\n  up{job=\"x\"} 3 4\n", q: "irate(up[60s])", ts: at(10)},
		{id: "NM24", load: "load 10s\n  up{job=\"x\"} 3 4\n", q: "increase(up[60s])", ts: at(10)},
		{id: "NM25", load: "load 10s\n  up{job=\"x\"} 3 4\n", q: "resets(up[60s])", ts: at(10)},
		{id: "NM26", load: "load 10s\n  up{job=\"x\"} 3 4\n", q: "timestamp(up)", ts: at(10)},
		{id: "NM27", load: "load 10s\n  up{job=\"x\"} 3 4\n", q: "label_join(up, \"j\", \"-\", \"job\")", ts: at(10)},
		{id: "NM28", load: "load 10s\n  up{job=\"x\"} 3 4\n", q: "clamp(up, 0, 2)", ts: at(10)},
		{id: "NM29", load: "load 10s\n  up{job=\"x\"} 3 4\n", q: "histogram_quantile(0.5, up)", ts: at(10)},
		{id: "NM30", load: "load 10s\n  up{job=\"x\"} 3 4\n", q: "ceil(up)", ts: at(10)},
		{id: "NM31", load: "load 10s\n  up{job=\"x\"} 3 4\n", q: "sum by (job) (up)", ts: at(10)},
		{id: "NM32", load: "load 10s\n  up{job=\"x\"} 3 4\n", q: "sum(up)", ts: at(10)},
		{id: "NM33", load: "load 10s\n  up{job=\"x\"} 3 4\n", q: "max(up)", ts: at(10)},
		{id: "NM34", load: "load 10s\n  up{job=\"x\"} 3 4\n", q: "topk(1, up)", ts: at(10)},
		{id: "NM35", load: "load 10s\n  up{job=\"x\"} 3 4\n", q: "count_values(\"v\", up)", ts: at(10)},
		{id: "NM36", load: "load 10s\n  up{job=\"x\"} 3 4\n", q: "quantile(0.5, up)", ts: at(10)},
		{id: "NM37", load: "load 10s\n  up{job=\"x\"} 3 4\n", q: "sum_over_time(up[60s])", ts: at(10)},
		{id: "NM38", load: "load 10s\n  up{job=\"x\"} 3 4\n", q: "present_over_time(up[60s])", ts: at(10)},
		{id: "NM39", load: "load 10s\n  up{job=\"x\"} 3 4\n", q: "first_over_time(up[60s])", ts: at(10)},
		{id: "NM40", load: "load 10s\n  up{job=\"x\"} 3 4\n", q: "stddev_over_time(up[60s])", ts: at(10)},
		{id: "NM41", load: "load 10s\n  up{job=\"x\"} 3 4\n", q: "holt_winters(up[60s], 0.5, 0.5)", ts: at(10)},
		{id: "NM42", load: "load 10s\n  up{job=\"x\"} 3 4\n", q: "day_of_week(up)", ts: at(10)},
		{id: "NM43", load: "load 10s\n  up{job=\"x\"} 3 4\n", q: "scalar(up)", ts: at(10)},
		{id: "NM44", load: "load 10s\n  up{job=\"x\"} 3 4\n", q: "vector(1)", ts: at(10)},
		{id: "NM45", load: "load 10s\n  up{job=\"x\"} 3 4\n", q: "-up", ts: at(10)},
		{id: "NM46", load: "load 10s\n  up{job=\"x\"} 3 4\n", q: "up @ 0", ts: at(10)},
	}
	for _, c := range cases {
		run(t, eng, c)
	}
}
