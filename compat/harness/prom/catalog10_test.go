package scratch

import (
	"testing"
	"time"

)

func TestCatalog10(t *testing.T) {
	eng := newEng(t)
	T0 := time.Unix(0, 0).UTC()
	at := func(s int) time.Time { return T0.Add(time.Duration(s) * time.Second) }
	atms := func(ms int) time.Time { return T0.Add(time.Duration(ms) * time.Millisecond) }
	g := "load 10s\n  g 100 110 120 130\n"
	cases := []cs{
		{id: "TH1", load: g, q: "delta(g[60s])", ts: atms(48900)},
		{id: "TH2", load: g, q: "delta(g[60s])", ts: at(49)},
		{id: "TH3", load: g, q: "delta(g[60s])", ts: atms(49100)},
		{id: "TH4", load: g, q: "delta(g[60s])", ts: at(50)},
		{id: "ZC1", load: "load 10s\n  c 1 11 21 31\n", q: "increase(c[60s])", ts: at(30)},
		{id: "ZC2", load: "load 10s\n  c 5 10 15 20\n", q: "increase(c[60s])", ts: at(30)},
		{id: "ZC3", load: "load 10s\n  c 1 11 21 31\n", q: "rate(c[60s])", ts: at(30)},
		{id: "ZC4", load: "load 10s\n  c -5 0 5 10\n", q: "increase(c[60s])", ts: at(30)},
		{id: "HA1", load: "load 10s\n  f{s=\"a\"} 1\n  f{s=\"b\"} {{count:4 sum:10 buckets:[1 2 1]}}\n", q: "sum(f)", ts: at(0)},
		{id: "HA2", load: "load 10s\n  f{s=\"a\"} 1\n  f{s=\"b\"} {{count:4 sum:10 buckets:[1 2 1]}}\n", q: "max(f)", ts: at(0)},
		{id: "HA3", load: "load 10s\n  h 1 {{count:4 sum:10 buckets:[1 2 1]}} 3\n", q: "deriv(h[60s])", ts: at(10)},
		{id: "HA4", load: "load 10s\n  h 1 {{count:4 sum:10 buckets:[1 2 1]}} 3\n", q: "avg_over_time(h[60s])", ts: at(20)},
		{id: "HA5", load: "load 10s\n  h 1 {{count:4 sum:10 buckets:[1 2 1]}} 3\n", q: "changes(h[60s])", ts: at(20)},
		{id: "HA6", load: "load 10s\n  h 1 {{count:4 sum:10 buckets:[1 2 1]}} 3\n", q: "irate(h[60s])", ts: at(20)},
	}
	for _, c := range cases {
		run(t, eng, c)
	}
}
