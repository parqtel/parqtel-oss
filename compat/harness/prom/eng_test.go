package scratch

import (
	"os"
	"testing"
	"time"

	"github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/promql/parser"
	"github.com/prometheus/prometheus/promql/promqltest"
)

// newEng returns the test engine (PROM_MODE=test), production defaults (default) or production defaults plus experimental functions (PROM_MODE=experimental).
func newEng(t *testing.T) *promql.Engine {
	if os.Getenv("PROM_MODE") == "test" {
		return promqltest.NewTestEngine(t, false, 5*time.Minute, 10000)
	}
	return promqltest.NewTestEngineWithOpts(t, promql.EngineOpts{
		MaxSamples: 10000, Timeout: 100 * time.Second,
		NoStepSubqueryIntervalFn: func(int64) int64 { return 60000 },
		EnableAtModifier: true, EnableNegativeOffset: true,
		LookbackDelta: 5 * time.Minute,
		Parser: parser.NewParser(parser.Options{EnableExperimentalFunctions: os.Getenv("PROM_MODE") == "experimental"}),
	})
}
