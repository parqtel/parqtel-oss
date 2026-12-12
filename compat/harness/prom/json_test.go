package scratch

import (
	"math"
	"fmt"
	"testing"

	jsoniter "github.com/json-iterator/go"
	"github.com/prometheus/prometheus/util/jsonutil"
	"github.com/prometheus/prometheus/model/value"
)

func TestJSONFloat(t *testing.T) {
	for _, f := range []float64{0.1, 1e21, 1e-7, -2.5, 0, 1e20, 123456789, 0.000001, 1.5e-6, posInf(), negInf(), nanv()} {
		s := jsoniter.NewStream(jsoniter.ConfigDefault, nil, 64)
		jsonutil.MarshalFloat(f, s)
		fmt.Println("JSON", f, "=>", string(s.Buffer()))
	}
	fmt.Println("STALE_IS", value.IsStaleNaN(math.Float64frombits(value.StaleNaN)))
}
func posInf() float64 { var z float64; return 1 / z }
func negInf() float64 { var z float64; return -1 / z }
func nanv() float64 { var z float64; return z / z }
