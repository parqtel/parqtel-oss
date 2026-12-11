package scratch

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/promql/promqltest"
)

type cs struct{ id, load, q string; ts time.Time; rng bool; start, end time.Time; step time.Duration }

func run(t *testing.T, eng promql.QueryEngine, c cs) {
	st := promqltest.LoadedStorage(t, c.load)
	defer st.Close()
	ctx := context.Background()
	var qry promql.Query
	var err error
	if c.rng {
		qry, err = eng.NewRangeQuery(ctx, st, nil, c.q, c.start, c.end, c.step)
	} else {
		qry, err = eng.NewInstantQuery(ctx, st, nil, c.q, c.ts)
	}
	if err != nil { fmt.Printf("%s | %s | PARSE/PLAN ERR: %v\n", c.id, c.q, err); return }
	res := qry.Exec(ctx)
	if res.Err != nil { fmt.Printf("%s | %s | EXEC ERR: %v\n", c.id, c.q, res.Err); qry.Close(); return }
	fmt.Printf("%s | %s | %s", c.id, c.q, res.Value.String())
	if w := res.Warnings; len(w) > 0 { fmt.Printf(" | WARN: %v", w) }
	fmt.Println()
	qry.Close()
}

func TestCatalog(t *testing.T) {
	eng := newEng(t)
	T0 := time.Unix(0, 0).UTC()
	at := func(s int) time.Time { return T0.Add(time.Duration(s) * time.Second) }
	cases := []cs{
		{id: "R1", load: "load 10s\n  c 0 10 20 30 40 50 60 70 80 90\n", q: "rate(c[60s])", ts: at(90)},
		{id: "R1b", load: "load 10s\n  c 0 10 20 30 40 50 60 70 80 90\n", q: "increase(c[60s])", ts: at(90)},
		{id: "R2", load: "load 10s\n  c 100 110 120 0 10 20\n", q: "increase(c[60s])", ts: at(50)},
		{id: "R3", load: "load 10s\n  c 0 10 20 30\n", q: "rate(c[60s])", ts: at(30)},
		{id: "R4", load: "load 10s\n  c 0 0 0 0 5\n", q: "rate(c[60s])", ts: at(40)},
		{id: "I1", load: "load 10s\n  c 5\n", q: "irate(c[60s])", ts: at(0)},
		{id: "I2", load: "load 10s\n  c 5 3 9\n", q: "irate(c[60s])", ts: at(20)},
		{id: "I3", load: "load 10s\n  c 5 3 9\n", q: "idelta(c[60s])", ts: at(20)},
		{id: "I4", load: "load 10s\n  c 5 9 3\n", q: "idelta(c[60s])", ts: at(20)},
		{id: "D1", load: "load 10s\n  g 0 10 20 30\n", q: "deriv(g[60s])", ts: at(30)},
		{id: "D2", load: "load 10s\n  g 1 3 2 4\n", q: "deriv(g[60s])", ts: at(30)},
		{id: "D3", load: "load 10s\n  g 5\n", q: "deriv(g[60s])", ts: at(0)},
		{id: "P1", load: "load 10s\n  g 0 10 20 30\n", q: "predict_linear(g[60s], 60)", ts: at(30)},
		{id: "P2", load: "load 10s\n  g 1 1 1 1\n", q: "predict_linear(g[60s], 60)", ts: at(30)},
		{id: "L1", load: "load 1m\n  m 1\n", q: "m", ts: at(300)},
		{id: "L2", load: "load 1m\n  m 1\n", q: "m", ts: at(301)},
		{id: "L3", load: "load 1m\n  m 1\n", q: "m", ts: at(299)},
		{id: "S1", load: "load 10s\n  m 1 _ _ stale\n", q: "m", ts: at(30)},
		{id: "N1", load: "load 10s\n  x 1 2 3\n", q: "x / 0", ts: at(20)},
		{id: "N2", load: "load 10s\n  x 0 0 0\n", q: "x / 0", ts: at(20)},
		{id: "N3", load: "load 10s\n  x 1 NaN 3\n", q: "max(x)", ts: at(20)},
		{id: "N4", load: "load 10s\n  x NaN 1 3\n", q: "min(x)", ts: at(20)},
		{id: "E1", load: "load 10s\n  x 1\n", q: "absent(nothere)", ts: at(0)},
		{id: "E2", load: "load 10s\n  x 1\n", q: "nothere", ts: at(0)},
		{id: "E3", load: "load 10s\n  x 1\n", q: "absent(x{a=\"b\"})", ts: at(0)},
		{id: "M1", load: "load 10s\n  a{k=\"1\"} 1\n  a{k=\"1\",z=\"q\"} 2\n  b{k=\"1\"} 3\n", q: "a * on(k) b", ts: at(0)},
		{id: "M2", load: "load 10s\n  a{k=\"1\",i=\"x\"} 1\n  a{k=\"1\",i=\"y\"} 2\n  b{k=\"1\"} 3\n", q: "a * on(k) b", ts: at(0)},
		{id: "M3", load: "load 10s\n  a{k=\"1\"} 1\n  b{k=\"1\",i=\"x\"} 3\n  b{k=\"1\",i=\"y\"} 4\n", q: "a * on(k) group_left b", ts: at(0)},
		{id: "M4", load: "load 10s\n  a{k=\"1\"} 1\n  b{k=\"1\"} 3\n", q: "a + b", ts: at(0)},
		{id: "NM1", load: "load 10s\n  up{job=\"x\"} 3\n", q: "up + 1", ts: at(0)},
		{id: "NM2", load: "load 10s\n  up{job=\"x\"} 3\n", q: "rate(up[60s])", ts: at(0)},
		{id: "NM3", load: "load 10s\n  up{job=\"x\"} 3 3 3\n", q: "abs(up)", ts: at(20)},
		{id: "NM4", load: "load 10s\n  up{job=\"x\"} 3 3 3\n", q: "timestamp(up)", ts: at(20)},
		{id: "NM5", load: "load 10s\n  up{job=\"x\"} 3 3 3\n", q: "up offset 0s", ts: at(20)},
		{id: "NM6", load: "load 10s\n  up{job=\"x\"} 3 3 3\n", q: "last_over_time(up[60s])", ts: at(20)},
		{id: "LR1", load: "load 10s\n  x{a=\"foo\"} 1\n", q: "label_replace(x, \"b\", \"$1\", \"a\", \"fo\")", ts: at(0)},
		{id: "LR2", load: "load 10s\n  x{a=\"foo\"} 1\n", q: "label_replace(x, \"b\", \"$1\", \"a\", \"(fo)\")", ts: at(0)},
		{id: "LR3", load: "load 10s\n  x{a=\"foo\"} 1\n", q: "label_replace(x, \"__name__\", \"y\", \"a\", \"foo\")", ts: at(0)},
		{id: "LJ1", load: "load 10s\n  x{a=\"foo\"} 1\n", q: "label_join(x, \"b\", \"-\", \"a\", \"a\")", ts: at(0)},
		{id: "F1", load: "load 10s\n  x 0.1 1e21 0.0000001 -2.5\n", q: "x", ts: at(30)},
		{id: "F2", load: "load 10s\n  x 1e-7 1e21 0.0000001 -2.5\n", q: "x", ts: at(30)},
		{id: "F3", load: "load 10s\n  x 1 2 3 4 5\n", q: "x", rng: true, start: at(0), end: at(35), step: 15 * time.Second},
		{id: "F4", load: "load 10s\n  x 1 2 3 4 5\n", q: "x", rng: true, start: at(0), end: at(40), step: 20 * time.Second},
		{id: "CH1", load: "load 10s\n  x 1 1 NaN NaN 2\n", q: "changes(x[60s])", ts: at(40)},
		{id: "RS1", load: "load 10s\n  x 1 0 2 1 0\n", q: "resets(x[60s])", ts: at(40)},
	}
	for _, c := range cases {
		run(t, eng, c)
	}
	_ = os.Stdout
}
