package scratch

import (
	"testing"
	"time"

)

func TestCatalog5(t *testing.T) {
	eng := newEng(t)
	T0 := time.Unix(0, 0).UTC()
	at := func(s int) time.Time { return T0.Add(time.Duration(s) * time.Second) }
	l := "load 10s\n  c 0 10 20 30 40 50 60\n"
	cases := []cs{
		{id: "W1", load: l, q: "count_over_time(c[60s])", ts: at(60)},
		{id: "W2", load: l, q: "count_over_time(c[60s])", ts: at(59)},
		{id: "W3", load: l, q: "sum_over_time(c[60s])", ts: at(60)},
		{id: "RS2", load: "load 10s\n  c 1 0 0 NaN 1\n", q: "resets(c[60s])", ts: at(40)},
		{id: "CH2", load: "load 10s\n  x 1 1 NaN NaN 2\n", q: "changes(x[60s])", ts: at(40)},
		{id: "D4", load: "load 10s\n  g 1 3 2 4\n", q: "predict_linear(g[60s], 0)", ts: at(30)},
		{id: "D5", load: "load 10s\n  g 1 3 2 4\n", q: "predict_linear(g[60s], 0)", ts: at(40)},
		{id: "D6", load: "load 10s\n  g 1 3 2 4\n", q: "deriv(g[30s])", ts: at(30)},
		{id: "D7", load: "load 10s\n  g 1 Inf Inf\n", q: "deriv(g[60s])", ts: at(20)},
		{id: "D8", load: "load 10s\n  g Inf Inf\n", q: "deriv(g[60s])", ts: at(10)},
		{id: "D9", load: "load 10s\n  g 7 7 7\n", q: "deriv(g[60s])", ts: at(20)},
		{id: "AB1", load: "load 10s\n  x 1\n", q: "absent(nothere{job=\"a\", job=\"b\"})", ts: at(0)},
		{id: "AB2", load: "load 10s\n  x 1\n", q: "absent(nothere{job=\"a\", env=~\"b\"})", ts: at(0)},
		{id: "AB3", load: "load 10s\n  x{a=\"1\"} 1\n", q: "absent(x{a=\"2\"})", ts: at(0)},
		{id: "SC1", load: "load 10s\n  x{a=\"1\"} 1\n  x{a=\"2\"} 2\n", q: "scalar(x)", ts: at(0)},
		{id: "SC2", load: "load 10s\n  x{a=\"1\"} 1\n  x{a=\"2\"} 2\n", q: "vector(scalar(x))", ts: at(0)},
		{id: "SET1", load: "load 10s\n  a{k=\"1\",z=\"1\"} 1\n  b{k=\"1\",z=\"2\"} 3\n", q: "a and on(k) b", ts: at(0)},
		{id: "SET2", load: "load 10s\n  a{k=\"1\",z=\"1\"} 1\n  b{k=\"1\",z=\"2\"} 3\n", q: "a and b", ts: at(0)},
		{id: "SET3", load: "load 10s\n  a{k=\"1\",z=\"1\"} 1\n  b{k=\"1\",z=\"2\"} 3\n", q: "a or on(k) b", ts: at(0)},
		{id: "SET4", load: "load 10s\n  a{k=\"1\",z=\"1\"} 1\n  b{k=\"1\",z=\"2\"} 3\n", q: "a unless ignoring(z) b", ts: at(0)},
		{id: "SET5", load: "load 10s\n  a{k=\"1\"} 1\n  b{k=\"1\"} 3\n", q: "a and b", ts: at(0)},
		{id: "CMP1", load: "load 10s\n  a{k=\"1\"} 1\n  b{k=\"1\"} 1\n", q: "a == on(k) b", ts: at(0)},
		{id: "CMP2", load: "load 10s\n  a{k=\"1\"} 1\n", q: "a == 2", ts: at(0)},
	}
	for _, c := range cases {
		run(t, eng, c)
	}
}
