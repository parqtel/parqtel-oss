package scratch

import (
	"testing"
	"time"
)

func TestCatalog12(t *testing.T) {
	eng := newEng(t)
	T0 := time.Unix(0, 0).UTC()
	at := func(s int) time.Time { return T0.Add(time.Duration(s) * time.Second) }
	for _, q := range []string{"1 < x", "x < 5", "5 > bool x", "1 == x", "3 == x", "3 + x"} {
		run(t, eng, cs{id: "SCMP", load: "load 10s\n  x{a=\"1\"} 3\n", q: q, ts: at(0)})
	}
}
