package scratch

import (
	"testing"
	"time"

)

func TestCatalog4(t *testing.T) {
	eng := newEng(t)
	T0 := time.Unix(0, 0).UTC()
	at := func(s int) time.Time { return T0.Add(time.Duration(s) * time.Second) }
	atms := func(ms int) time.Time { return T0.Add(time.Duration(ms) * time.Millisecond) }
	cl := "load 10s\n  c 0 10 20 30\n"
	cases := []cs{
		{id: "R7", load: cl, q: "increase(c[60s])", ts: at(41)},
		{id: "R8", load: cl, q: "increase(c[60s])", ts: atms(40900)},
		{id: "R9", load: cl, q: "increase(c[60s])", ts: at(40)},
		{id: "EV1", load: "load 10s\n  x 1\n", q: "scalar(nothere)", ts: at(0)},
		{id: "EV2", load: "load 10s\n  x 1\n", q: "sum(nothere)", ts: at(0)},
		{id: "EV3", load: "load 10s\n  x 1\n", q: "count(nothere)", ts: at(0)},
		{id: "EV4", load: "load 10s\n  x 1\n", q: "x + on() nothere", ts: at(0)},
		{id: "EV5", load: "load 10s\n  x 1\n", q: "x or nothere", ts: at(0)},
		{id: "EV6", load: "load 10s\n  x 1\n", q: "x and on() nothere", ts: at(0)},
		{id: "EV7", load: "load 10s\n  x 1\n", q: "x unless on() nothere", ts: at(0)},
		{id: "EV8", load: "load 10s\n  x 1\n", q: "sum by (a) (nothere)", ts: at(0)},
		{id: "EV9", load: "load 10s\n  x 1\n", q: "rate(nothere[1m])", ts: at(0)},
		{id: "EV10", load: "load 10s\n  x 1\n", q: "absent(sum(nothere))", ts: at(0)},
		{id: "EV11", load: "load 10s\n  x 1\n", q: "absent(nothere{job=~\"a\", env=\"b\"})", ts: at(0)},
		{id: "EV12", load: "load 10s\n  x 1\n", q: "absent(nothere{job=\"a\", job=\"b\"})", ts: at(0)},
		{id: "EV13", load: "load 10s\n  x 1\n", q: "vector(scalar(nothere))", ts: at(0)},
		{id: "DUP1", load: "load 10s\n  a{j=\"1\"} 1 2\n  b{j=\"1\"} 1 2\n", q: "max_over_time({__name__=~\"a|b\"}[30s])", ts: at(10)},
		{id: "DUP2", load: "load 10s\n  x{s=\"1\"} 1\n  x{s=\"2\"} 2\n", q: "label_replace(x, \"s\", \"same\", \"s\", \".*\")", ts: at(0)},
		{id: "DUP3", load: "load 10s\n  a{j=\"1\"} 1\n  b{j=\"1\"} 1\n", q: "{__name__=~\"a|b\"} * 1", ts: at(0)},
		{id: "DUP4", load: "load 10s\n  a{j=\"1\"} 1\n  b{j=\"1\"} 1\n", q: "label_join({__name__=~\"a|b\"}, \"__name__\", \"\", \"j\")", ts: at(0)},
		{id: "M7", load: "load 10s\n  a{k=\"1\"} 1\n  a{k=\"1\",z=\"q\"} 2\n  b{k=\"1\"} 3\n", q: "b * on(k) a", ts: at(0)},
		{id: "M8", load: "load 10s\n  a{k=\"1\"} 1\n  a{k=\"2\"} 2\n  b{k=\"1\"} 3\n", q: "a * on(k) b", ts: at(0)},
		{id: "M9", load: "load 10s\n  a{k=\"1\",z=\"q\"} 1\n  b{k=\"1\",w=\"r\"} 3\n", q: "a * on(k) group_left(w) b", ts: at(0)},
		{id: "M10", load: "load 10s\n  a{k=\"1\"} 1\n  a{k=\"1\",z=\"q\"} 2\n  b{k=\"1\"} 3\n", q: "a * on(k) group_left b", ts: at(0)},
		{id: "M11", load: "load 10s\n  a{k=\"1\"} 1\n  b{k=\"1\"} 3\n", q: "a and b", ts: at(0)},
		{id: "M12", load: "load 10s\n  a{k=\"1\"} 1\n  b{k=\"1\"} 3\n", q: "a and on(k) group_left b", ts: at(0)},
		{id: "LR4", load: "load 10s\n  x{a=\"foo\"} 1\n", q: "label_replace(x, \"b\", \"$1\", \"a\", \"(foo)\")", ts: at(0)},
		{id: "LR5", load: "load 10s\n  x{a=\"foo\"} 1\n", q: "label_replace(x, \"a\", \"\", \"a\", \"foo\")", ts: at(0)},
		{id: "LR6", load: "load 10s\n  x{a=\"foo\"} 1\n", q: "label_replace(x, \"b\", \"$1\", \"a\", \"f(o)o\")", ts: at(0)},
		{id: "LR7", load: "load 10s\n  x{a=\"foo\"} 1\n", q: "label_replace(x, \"b\", \"y-$1\", \"missing\", \"(.*)\")", ts: at(0)},
		{id: "LR8", load: "load 10s\n  x{a=\"foo\"} 1\n", q: "label_replace(x, \"b\", \"$2\", \"a\", \"(f)(o)o\")", ts: at(0)},
		{id: "LR9", load: "load 10s\n  x{a=\"foo\"} 1\n", q: "label_replace(x, \"b\", \"v\", \"a\", \"fo|foo\")", ts: at(0)},
		{id: "LR10", load: "load 10s\n  x{a=\"foo\"} 1\n", q: "label_replace(x, \"b\", \"v\", \"a\", \"(\")", ts: at(0)},
		{id: "LR11", load: "load 10s\n  x{a=\"foo\"} 1\n", q: "label_replace(x, \"1b\", \"v\", \"a\", \"foo\")", ts: at(0)},
		{id: "LJ2", load: "load 10s\n  x{a=\"foo\"} 1\n", q: "label_join(x, \"b\", \"-\", \"a\", \"nope\")", ts: at(0)},
		{id: "LJ3", load: "load 10s\n  x{a=\"foo\"} 1\n", q: "label_join(x, \"b\", \"-\")", ts: at(0)},
		{id: "NM47", load: "load 10s\n  up{job=\"x\"} 3 4\n", q: "sum(up) by (__name__)", ts: at(10)},
		{id: "NM48", load: "load 10s\n  up{job=\"x\"} 3 4\n", q: "absent(up)", ts: at(10)},
		{id: "NM49", load: "load 10s\n  up{job=\"x\"} 3 4\n", q: "up and up", ts: at(10)},
		{id: "NM50", load: "load 10s\n  up{job=\"x\"} 3 4\n", q: "up or up", ts: at(10)},
		{id: "NM51", load: "load 10s\n  up{job=\"x\"} 3 4\n", q: "up == 4", ts: at(10)},
		{id: "NM52", load: "load 10s\n  up{job=\"x\"} 3 4\n", q: "sort_desc(up)", ts: at(10)},
		{id: "NM53", load: "load 10s\n  up{job=\"x\"} 3 4\n", q: "up[30s]", ts: at(10)},
		{id: "NM54", load: "load 10s\n  up{job=\"x\"} 3 4\n", q: "avg(up)", ts: at(10)},
		{id: "NM55", load: "load 10s\n  up{job=\"x\"} 3 4\n", q: "bottomk(1, up)", ts: at(10)},
	}
	for _, c := range cases {
		run(t, eng, c)
	}
}
