package scratch

import (
	"testing"
	"time"
)

func TestCatalog13(t *testing.T) {
	eng := newEng(t)
	T0 := time.Unix(0, 0).UTC()
	at := func(s int) time.Time { return T0.Add(time.Duration(s) * time.Second) }
	two := "load 10s\n  a{k=\"1\"} 1\n  b{k=\"1\"} 1\n"
	for i, q := range []string{"a == b", "a == bool b", "a + b", "a > b", "a and b", "label_join(a, \"__name__\", \"-\", \"k\")", "a * on(k) group_left b", "a == on(k) group_left b"} {
		run(t, eng, cs{id: "NR" + string(rune('A'+i)), load: two, q: q, ts: at(0)})
	}
	run(t, eng, cs{id: "RSORT", load: "load 10s\n  x{s=\"a\"} 2\n  x{s=\"b\"} 1\n", q: "sort(x)", ts: at(0)})
	run(t, eng, cs{id: "RSUM", load: "load 10s\n  x{s=\"a\"} 2\n  x{s=\"b\"} 1\n", q: "sum(x)", ts: at(0)})
}
