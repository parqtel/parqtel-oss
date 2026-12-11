package scratch

import (
	"testing"
	"time"
)

func TestCatalog14(t *testing.T) {
	eng := newEng(t)
	T0 := time.Unix(0, 0).UTC()
	at := func(s int) time.Time { return T0.Add(time.Duration(s) * time.Second) }
	ld := "load 10s\n  x{a=\"foo\"} 1\n  x{a=\"xfoox\"} 2\n  x{a=\"fo\"} 3\n"
	for _, q := range []string{`x{a=~"fo"}`, `x{a=~"fo|foo"}`, `x{a=~"foo"}`, `x{a!~"fo"}`, `x{a=~".*foo.*"}`, `x{a=~"f.*"}`} {
		run(t, eng, cs{id: "RX", load: ld, q: q, ts: at(0)})
	}
}
