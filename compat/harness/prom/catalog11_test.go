package scratch

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/prometheus/prometheus/promql/promqltest"
)

func TestCatalog11(t *testing.T) {
	eng := newEng(t)
	T0 := time.Unix(0, 0).UTC()
	at := func(s int) time.Time { return T0.Add(time.Duration(s) * time.Second) }
	run(t, eng, cs{id: "MINNAN", load: "load 10s\n  x NaN\n", q: "min(x)", ts: at(0)})
	run(t, eng, cs{id: "MINNAN2", load: "load 10s\n  x{s=\"1\"} NaN\n  x{s=\"2\"} NaN\n", q: "max(x)", ts: at(0)})
	run(t, eng, cs{id: "INFLIT", load: "load 10s\n  x 1 2\n", q: "x * -Inf", ts: at(0)})
	run(t, eng, cs{id: "NEG0", load: "load 10s\n  x 1\n", q: "-x * 0", ts: at(0)})
	st := promqltest.LoadedStorage(t, "load 10s\n  c 0 10\n  c_total 0 10\n  f{s=\"a\"} 1\n  f{s=\"b\"} {{count:4 sum:10 buckets:[1 2 1]}}\n  h 1 {{count:4 sum:10 buckets:[1 2 1]}} 3\n  m_sum 1 2\n  g 1 2\n")
	defer st.Close()
	for _, x := range []struct{ q string; s int }{
		{"rate(c[60s])", 10}, {"increase(c[60s])", 10}, {"irate(c[60s])", 10}, {"delta(c[60s])", 10}, {"rate(c_total[60s])", 10}, {"rate(m_sum[60s])", 10},
		{"sum(f)", 0}, {"max(f)", 0}, {"min(f)", 0}, {"avg(f)", 0}, {"deriv(h[60s])", 10}, {"avg_over_time(h[60s])", 20}, {"rate(h[60s])", 20},
		{"histogram_quantile(0.5, c)", 10}, {"predict_linear(h[60s], 10)", 10}, {"idelta(h[60s])", 20}, {"changes(h[60s])", 20},
		{"resets(h[60s])", 20}, {"sum_over_time(h[60s])", 20}, {"max_over_time(h[60s])", 20},
	} {
		qry, err := eng.NewInstantQuery(context.Background(), st, nil, x.q, at(x.s))
		if err != nil { fmt.Printf("ANNO %s | ERR %v\n", x.q, err); continue }
		res := qry.Exec(context.Background())
		w, i := res.Warnings.AsStrings(x.q, 0, 0)
		val := ""
		if res.Err == nil { val = res.Value.String() } else { val = "ERR " + res.Err.Error() }
		fmt.Printf("ANNO %s @%d | val=%q warnings=%q infos=%q\n", x.q, x.s, val, w, i)
		qry.Close()
	}
}
