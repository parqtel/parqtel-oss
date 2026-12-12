package scratch

import (
	"testing"
	"time"

)

func TestCatalog8(t *testing.T) {
	eng := newEng(t)
	T0 := time.Unix(0, 0).UTC()
	at := func(s int) time.Time { return T0.Add(time.Duration(s) * time.Second) }
	cl := "load 10s\n  c 0 10 20 30\n"
	cases := []cs{
		{id: "SQ1", load: cl, q: "sum_over_time(vector(time())[30s:10s])", ts: at(34)},
		{id: "SQ2", load: cl, q: "sum_over_time(vector(time())[30s:10s])", ts: at(30)},
		{id: "SQ3", load: cl, q: "count_over_time(vector(time())[30s:10s])", ts: at(34)},
		{id: "PL1", load: "load 10s\n  g 0 10 20 30\n", q: "predict_linear(g[60s], 30+30)", ts: at(30)},
	}
	for _, c := range cases {
		run(t, eng, c)
	}
}
