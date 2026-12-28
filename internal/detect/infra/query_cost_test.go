package infra

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/FireAnomaly/deploy-watcher/internal/clients"
	"github.com/FireAnomaly/deploy-watcher/internal/config"
)

// TestConnectionQueryCost measures each connections signal against a real
// VictoriaMetrics endpoint. It is opt-in because it requires a seeded stand:
//
//	docker run -d --rm -p 127.0.0.1:18428:8428 victoriametrics/victoria-metrics:v1.102.1
//	CONNECTIONS_COST_URL=http://127.0.0.1:18428 go test ./internal/detect/infra -run QueryCost -v
func TestConnectionQueryCost(t *testing.T) {
	base := os.Getenv("CONNECTIONS_COST_URL")
	if base == "" {
		t.Skip("set CONNECTIONS_COST_URL to a seeded VictoriaMetrics endpoint")
	}
	client := clients.NewPrometheusClient("", base, "", "", 60*time.Second)
	now := time.Now().UTC()
	scenarios := []struct {
		name    string
		cfg     config.ConnectionsConfig
		guarded bool
	}{
		{
			name: "legacy 6h/1m no cap",
			cfg: config.ConnectionsConfig{
				BaselineWindow:    config.Duration{Duration: 6 * time.Hour},
				Step:              config.Duration{Duration: time.Minute},
				MaxBaselinePoints: 100000,
			},
		},
		{
			name: "user 6h/1m capped at 60",
			cfg: config.ConnectionsConfig{
				BaselineWindow:    config.Duration{Duration: 6 * time.Hour},
				Step:              config.Duration{Duration: time.Minute},
				MaxBaselinePoints: 60,
			},
			guarded: true,
		},
		{
			name: "new default 1h/5m",
			cfg: config.ConnectionsConfig{
				BaselineWindow:    config.Duration{Duration: time.Hour},
				Step:              config.Duration{Duration: 5 * time.Minute},
				MaxBaselinePoints: 60,
			},
			guarded: true,
		},
	}
	for _, scenario := range scenarios {
		t.Run(scenario.name, func(t *testing.T) {
			step := baselineStep(scenario.cfg)
			steps := int(scenario.cfg.BaselineWindow.Duration / step)
			t.Logf("effective step=%s steps=%d", step, steps)
			var totalPoints int64
			for _, spec := range connectionSignalSpecs() {
				start := time.Now()
				seriesList, err := client.QueryRange(context.Background(), spec.expr, now.Add(-scenario.cfg.BaselineWindow.Duration), now, step)
				elapsed := time.Since(start)
				if err != nil {
					t.Errorf("%s: %v", spec.id, err)
					continue
				}
				points := int64(steps * len(seriesList))
				totalPoints += points
				t.Logf("%-34s series=%-4d steps=%-4d points=%-7d duration=%s", spec.id, len(seriesList), steps, points, elapsed.Round(time.Millisecond))
				if scenario.guarded && steps > scenario.cfg.MaxBaselinePoints {
					t.Fatalf("%s requested %d steps above cap %d", spec.id, steps, scenario.cfg.MaxBaselinePoints)
				}
			}
			t.Logf("total estimated points per scan: %d", totalPoints)
		})
	}
}
