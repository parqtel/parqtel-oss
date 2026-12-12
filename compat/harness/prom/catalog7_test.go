package scratch

import (
	"testing"
	"time"

)

func TestCatalog7(t *testing.T) {
	eng := newEng(t)
	T0 := time.Unix(0, 0).UTC()
	at := func(s int) time.Time { return T0.Add(time.Duration(s) * time.Second) }
	atms := func(ms int) time.Time { return T0.Add(time.Duration(ms) * time.Millisecond) }
	cl := "load 10s\n  c 0 10 20 30\n"
	cases := []cs{
		{id: "R10", load: cl, q: "increase(c[60s])", ts: atms(41500)},
		{id: "R11", load: "load 10s\n  c 5\n", q: "rate(c[60s])", ts: at(0)},
		{id: "R12", load: "load 10s\n  c 5 5\n", q: "rate(c[60s])", ts: at(10)},
		{id: "R13", load: "load 10s\n  c 100 110\n", q: "rate(c[60s])", ts: at(10)},
		{id: "LRX", load: "load 10s\n  x{a=\"foo\"} 1\n", q: "label_replace(x, \"b\", \"$1x\", \"a\", \"(foo)\")", ts: at(0)},
		{id: "LRY", load: "load 10s\n  x{a=\"foo\"} 1\n", q: "label_replace(x, \"b\", \"${1}x\", \"a\", \"(foo)\")", ts: at(0)},
		{id: "LRN", load: "load 10s\n  x{a=\"foo\"} 1\n", q: "label_replace(x, \"b\", \"$1\", \"a\", \"fo\")", ts: at(0)},
		{id: "MINF", load: "load 10s\n  x{s=\"1\"} Inf\n", q: "min(x)", ts: at(0)},
		{id: "MINF2", load: "load 10s\n  x{s=\"1\"} NaN\n", q: "max(x)", ts: at(0)},
		{id: "MINF3", load: "load 10s\n  x NaN NaN\n", q: "max_over_time(x[60s])", ts: at(10)},
		{id: "MINF4", load: "load 10s\n  x NaN NaN\n", q: "min_over_time(x[60s])", ts: at(10)},
		{id: "AVG1", load: "load 10s\n  x 1 NaN\n", q: "avg_over_time(x[60s])", ts: at(10)},
		{id: "QO1", load: "load 10s\n  x 1 2 3 4\n", q: "quantile_over_time(0.5, x[60s])", ts: at(30)},
		{id: "SV1", load: "load 10s\n  x 1 2 3 4\n", q: "stdvar_over_time(x[60s])", ts: at(30)},
		{id: "OFF1", load: "load 10s\n  c 0 10 20 30\n", q: "c offset 10s", ts: at(30)},
		{id: "SUBQ1", load: cl, q: "max_over_time(c[30s:10s])", ts: at(30)},
		{id: "SUBQ2", load: cl, q: "max_over_time(c[30s:10s])", ts: at(35)},
		{id: "CNT1", load: "load 10s\n  x{a=\"1\"} 1\n  x{a=\"2\"} 1\n", q: "count(x)", ts: at(0)},
		{id: "GRP1", load: "load 10s\n  x{a=\"1\"} 1\n  x{a=\"2\"} 1\n", q: "sum without (a) (x)", ts: at(0)},
	}
	for _, c := range cases {
		run(t, eng, c)
	}
}
