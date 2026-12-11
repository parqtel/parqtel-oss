package scratch

import (
	"testing"
	"time"

)

func TestCatalog6(t *testing.T) {
	eng := newEng(t)
	T0 := time.Unix(0, 0).UTC()
	at := func(s int) time.Time { return T0.Add(time.Duration(s) * time.Second) }
	cases := []cs{
		{id: "TS1", load: "load 10s\n  up{job=\"x\"} 3\n", q: "timestamp(up)", ts: at(20)},
		{id: "TS2", load: "load 10s\n  up{job=\"x\"} 3\n", q: "timestamp(up + 0)", ts: at(20)},
		{id: "HQ1", load: "load 10s\n  b{le=\"1\"} 1\n  b{le=\"+Inf\"} 3\n", q: "histogram_quantile(0.5, b)", ts: at(0)},
		{id: "HQ2", load: "load 10s\n  up 3\n", q: "histogram_quantile(0.5, up)", ts: at(0)},
		{id: "IS1", load: "load 10s\n  c_total 0 10\n", q: "rate(c_total[60s])", ts: at(10)},
		{id: "CM", load: "load 10s\n  x{a=\"1\"} 1\n  x{a=\"2\"} 2\n", q: "label_replace(x, \"a\", \"\", \"a\", \"1\")", ts: at(0)},
	}
	for _, c := range cases {
		run(t, eng, c)
	}
}
