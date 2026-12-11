package scratch

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/prometheus/prometheus/promql/promqltest"
)

func TestCatalog9(t *testing.T) {
	eng := newEng(t)
	T0 := time.Unix(0, 0).UTC()
	at := func(s int) time.Time { return T0.Add(time.Duration(s) * time.Second) }
	cases := []cs{
		{id: "CMP3", load: "load 10s\n  z 0\n", q: "z == 0", ts: at(0)},
		{id: "CMP4", load: "load 10s\n  z 0\n", q: "z > -1", ts: at(0)},
		{id: "CMP5", load: "load 10s\n  z 0\n", q: "z != 0", ts: at(0)},
		{id: "CMP6", load: "load 10s\n  z NaN\n", q: "z == z", ts: at(0)},
		{id: "CMP7", load: "load 10s\n  z NaN\n", q: "z != 1", ts: at(0)},
		{id: "LJ4", load: "load 10s\n  x{a=\"foo\"} 1\n", q: "label_join(x, \"a\", \"\")", ts: at(0)},
	}
	for _, c := range cases {
		run(t, eng, c)
	}
	st := promqltest.LoadedStorage(t, "load 10s\n  c 0 10\n  h 1 {{count:4 sum:10 buckets:[1 2 1]}}\n")
	defer st.Close()
	for _, q := range []string{"rate(c[60s])", "rate(h[60s])", "histogram_quantile(0.5, c)"} {
		qry, _ := eng.NewInstantQuery(context.Background(), st, nil, q, at(10))
		res := qry.Exec(context.Background())
		w, i := res.Warnings.AsStrings(q, 0, 0)
		fmt.Printf("ANNO %s | warnings=%q infos=%q\n", q, w, i)
		qry.Close()
	}
}
