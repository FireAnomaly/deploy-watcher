package config

import (
	"testing"
	"time"
)

func TestApplicationContractRejectsAmbiguousOrUnobservableTargets(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*ApplicationsConfig)
	}{
		{"unscoped service", func(c *ApplicationsConfig) { c.Services[0].Namespace = "" }},
		{"missing independent telemetry", func(c *ApplicationsConfig) { c.Services[0].Telemetry = nil }},
		{"unbounded history", func(c *ApplicationsConfig) { c.HistoryRetention = Duration{Duration: time.Minute} }},
		{"cannot detect truncation", func(c *ApplicationsConfig) { c.MaxEntries = 5000 }},
		{"nonpositive threshold", func(c *ApplicationsConfig) { c.Services[0].MinCount = 0 }},
		{"negative hold", func(c *ApplicationsConfig) { c.Services[0].For = Duration{Duration: -time.Second} }},
		{"duplicate target", func(c *ApplicationsConfig) { c.Services = append(c.Services, c.Services[0]) }},
		{"unexplained exclusion", func(c *ApplicationsConfig) { c.Services[0].Exclusions = []ApplicationExclusion{{Type: "known"}} }},
		{"missing freshness bound", func(c *ApplicationsConfig) { c.Services[0].Telemetry[0].MaxAge = Duration{} }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := Default()
			cfg.Applications.Enabled = true
			cfg.Applications.Services = []ApplicationService{{Cluster: "production", Namespace: "apps", Name: "api-gateway", MinCount: 5, Telemetry: []ApplicationTelemetry{{Name: "pipeline", Query: "last_success_timestamp_seconds", MaxAge: Duration{Duration: time.Minute}}}}}
			tc.change(&cfg.Applications)
			if err := cfg.Validate(); err == nil {
				t.Fatal("invalid contract accepted")
			}
		})
	}
}
