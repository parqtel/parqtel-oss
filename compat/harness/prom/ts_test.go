package scratch

import (
	"fmt"
	"testing"

	jsoniter "github.com/json-iterator/go"
	"github.com/prometheus/prometheus/util/jsonutil"
)

func TestTS(t *testing.T) {
	for _, ms := range []int64{0, 1000, 1500, 1767227400000, 1234, 5, -1500} {
		s := jsoniter.NewStream(jsoniter.ConfigDefault, nil, 32)
		jsonutil.MarshalTimestamp(ms, s)
		fmt.Printf("TS %d => %s\n", ms, string(s.Buffer()))
	}
}
