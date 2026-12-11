package scratch

import (
	"context"
	"encoding/json"
	"math"
	"os"
	"sort"
	"strings"
	"testing"
	"time"

	jsoniter "github.com/json-iterator/go"
	"github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/promql/promqltest"
	"github.com/prometheus/prometheus/util/jsonutil"
)

type hcase struct {
	ID, Load, Query, Mode string
	At, Start, End, Step  float64
}
type hout struct {
	ID       string           `json:"id"`
	Type     string           `json:"type,omitempty"`
	Result   []map[string]any `json:"result"`
	Warnings []string         `json:"warnings"`
	Infos    []string         `json:"infos"`
	Error    string           `json:"error,omitempty"`
}

func ff(f float64) string {
	s := jsoniter.NewStream(jsoniter.ConfigDefault, nil, 32)
	jsonutil.MarshalFloat(f, s)
	b := s.Buffer()
	return string(b[1 : len(b)-1])
}
func sec(ms int64) float64 { return float64(ms) / 1000 }
func tm(x float64) time.Time {
	return time.Unix(0, 0).UTC().Add(time.Duration(int64(math.Round(x*1000))) * time.Millisecond)
}

func TestHarness(t *testing.T) {
	in, err := os.ReadFile(os.Getenv("CASES_IN"))
	if err != nil { t.Fatal(err) }
	var cases []hcase
	if err := json.Unmarshal(in, &cases); err != nil { t.Fatal(err) }
	eng := newEng(t)
	var outs []hout
	for _, c := range cases {
		o := hout{ID: c.ID, Result: []map[string]any{}, Warnings: []string{}, Infos: []string{}}
		func() {
			st := promqltest.LoadedStorage(t, c.Load)
			defer st.Close()
			ctx := context.Background()
			var qry promql.Query
			var err error
			if c.Mode == "range" {
				qry, err = eng.NewRangeQuery(ctx, st, nil, c.Query, tm(c.Start), tm(c.End), time.Duration(int64(math.Round(c.Step*1000)))*time.Millisecond)
			} else {
				qry, err = eng.NewInstantQuery(ctx, st, nil, c.Query, tm(c.At))
			}
			if err != nil { o.Error = "PARSE: " + err.Error(); return }
			defer qry.Close()
			res := qry.Exec(ctx)
			if res.Err != nil { o.Error = res.Err.Error(); return }
			w, i := res.Warnings.AsStrings(c.Query, 0, 0)
			o.Warnings, o.Infos = w, i
			// Storage returns series in hash order, which varies per run. Sort by metric so output is
			// deterministic, except for sort*() queries where the order is the result.
			if !strings.Contains(c.Query, "sort") {
				switch v := res.Value.(type) {
				case promql.Vector:
					sort.SliceStable(v, func(i, j int) bool { return v[i].Metric.String() < v[j].Metric.String() })
				case promql.Matrix:
					sort.SliceStable(v, func(i, j int) bool { return v[i].Metric.String() < v[j].Metric.String() })
				}
			}
			switch v := res.Value.(type) {
			case promql.Scalar:
				o.Type = "scalar"
				o.Result = append(o.Result, map[string]any{"metric": map[string]string{}, "value": []any{sec(v.T), ff(v.V)}})
			case promql.Vector:
				o.Type = "vector"
				for _, s := range v {
					m := map[string]any{"metric": s.Metric.Map()}
					if s.H != nil { m["histogram"] = s.H.String() } else { m["value"] = []any{sec(s.T), ff(s.F)} }
					o.Result = append(o.Result, m)
				}
			case promql.Matrix:
				o.Type = "matrix"
				for _, s := range v {
					vals := [][]any{}
					for _, p := range s.Floats { vals = append(vals, []any{sec(p.T), ff(p.F)}) }
					o.Result = append(o.Result, map[string]any{"metric": s.Metric.Map(), "values": vals})
				}
			}
		}()
		outs = append(outs, o)
	}
	b, _ := json.Marshal(outs)
	os.WriteFile(os.Getenv("CASES_OUT"), b, 0o644)
}
