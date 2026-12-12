package scratch

import (
	"testing"
	"time"

)

func TestCatalog3(t *testing.T) {
	eng := newEng(t)
	T0 := time.Unix(0, 0).UTC()
	at := func(s int) time.Time { return T0.Add(time.Duration(s) * time.Second) }
	cases := []cs{
		{id: "I5", load: "load 10s\n  c 5 9 3\n", q: "irate(c[60s])", ts: at(20)},
		{id: "N11", load: "load 10s\n  x{s=\"1\"} NaN\n  x{s=\"2\"} 2\n", q: "max(x)", ts: at(0)},
		{id: "N12", load: "load 10s\n  x{s=\"1\"} NaN\n  x{s=\"2\"} 2\n", q: "min(x)", ts: at(0)},
		{id: "N13", load: "load 10s\n  x{s=\"1\"} NaN\n  x{s=\"2\"} 2\n", q: "sum(x)", ts: at(0)},
		{id: "HM1", load: "load 10s\n  h 1 {{count:4 sum:10 buckets:[1 2 1]}} 3\n", q: "rate(h[60s])", ts: at(20)},
		{id: "HM2", load: "load 10s\n  h {{count:4 sum:10 buckets:[1 2 1]}} {{count:8 sum:20 buckets:[2 4 2]}}\n", q: "rate(h[60s])", ts: at(10)},
		{id: "HM3", load: "load 10s\n  h {{count:4 sum:10 buckets:[1 2 1]}} {{count:8 sum:20 buckets:[2 4 2]}}\n", q: "h", ts: at(10)},
		{id: "HM4", load: "load 10s\n  h 1 {{count:4 sum:10 buckets:[1 2 1]}}\n", q: "h", ts: at(10)},
		{id: "HM5", load: "load 10s\n  h {{count:4 sum:10 buckets:[1 2 1]}} {{count:8 sum:20 buckets:[2 4 2]}}\n", q: "sum(h)", ts: at(10)},
		{id: "HM6", load: "load 10s\n  h {{count:4 sum:10 buckets:[1 2 1]}} {{count:8 sum:20 buckets:[2 4 2]}}\n", q: "histogram_count(h)", ts: at(10)},
		{id: "HM7", load: "load 10s\n  h 1 {{count:4 sum:10 buckets:[1 2 1]}}\n", q: "histogram_count(h)", ts: at(10)},
		{id: "HM8", load: "load 10s\n  h 1 {{count:4 sum:10 buckets:[1 2 1]}}\n", q: "rate(h[60s])", ts: at(10)},
		{id: "HM9", load: "load 10s\n  h {{count:4 sum:10 buckets:[1 2 1]}}\n", q: "histogram_count(h)", ts: at(0)},
		{id: "DES1", load: "load 10s\n  x{s=\"1\"} 1\n  y{s=\"1\"} 2\n", q: "x + on() y", ts: at(0)},
	}
	for _, c := range cases {
		run(t, eng, c)
	}
}
