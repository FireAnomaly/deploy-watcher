package config

import (
	"fmt"
	"strings"
	"time"
)

// ApplicationsConfig controls the explicitly scoped application-error pilot.
type ApplicationsConfig struct {
	Enabled            bool                 `yaml:"enabled"`
	Mode               DeliveryMode         `yaml:"mode"`
	Shadow             bool                 `yaml:"shadow"`
	Window             Duration             `yaml:"window"`
	MaxEntries         int                  `yaml:"max_entries"`
	HistoryRetention   Duration             `yaml:"history_retention"`
	SpikeMultiplier    float64              `yaml:"spike_multiplier"`
	SpikeMinCount      int                  `yaml:"spike_min_count"`
	AlertOnKnownSteady *bool                `yaml:"alert_on_known_steady"`
	Services           []ApplicationService `yaml:"services"`
}

func (c ApplicationsConfig) EffectiveMode() DeliveryMode {
	if !c.Enabled {
		return ModeOff
	}
	if m := normalizeMode(c.Mode); m != "" {
		return m
	}
	return ModeRealtime
}

func (c ApplicationsConfig) ShouldAlertOnKnownSteady() bool {
	if c.AlertOnKnownSteady == nil {
		return true
	}
	return *c.AlertOnKnownSteady
}

type ApplicationService struct {
	Cluster    string                 `yaml:"cluster"`
	Namespace  string                 `yaml:"namespace"`
	Name       string                 `yaml:"name"`
	MinCount   int                    `yaml:"min_count"`
	For        Duration               `yaml:"for"`
	Telemetry  []ApplicationTelemetry `yaml:"telemetry"`
	Exclusions []ApplicationExclusion `yaml:"exclusions"`
}

// ApplicationTelemetry.Query must return Unix seconds of the last successful
// observation, not a counter value or the query's evaluation timestamp.
type ApplicationTelemetry struct {
	Name   string   `yaml:"name"`
	Query  string   `yaml:"query"`
	MaxAge Duration `yaml:"max_age"`
}

// ApplicationExclusion matches an exact normalized error type within one service.
type ApplicationExclusion struct {
	Type   string `yaml:"type"`
	Reason string `yaml:"reason"`
}

func defaultApplications() ApplicationsConfig {
	return ApplicationsConfig{
		Shadow: true, Window: Duration{10 * time.Minute}, MaxEntries: 1000,
		HistoryRetention: Duration{7 * time.Hour * 24},
		SpikeMultiplier:  3.0,
		SpikeMinCount:    5,
	}
}

func (c *ApplicationsConfig) validate() error {
	if !c.Enabled {
		return nil
	}
	if c.Window.Duration <= 0 || c.HistoryRetention.Duration < c.Window.Duration {
		return fmt.Errorf("applications: window must be positive and history_retention must cover window")
	}
	// Reserve one entry to detect incomplete Loki results (default server cap: 5000).
	if c.MaxEntries < 1 || c.MaxEntries > 4999 {
		return fmt.Errorf("applications.max_entries must be between 1 and 4999")
	}
	if len(c.Services) == 0 {
		return fmt.Errorf("applications.services must explicitly select at least one service")
	}
	seen := make(map[string]bool, len(c.Services))
	for i := range c.Services {
		s := &c.Services[i]
		s.Cluster, s.Namespace, s.Name = strings.TrimSpace(s.Cluster), strings.TrimSpace(s.Namespace), strings.TrimSpace(s.Name)
		if s.Cluster == "" || s.Namespace == "" || s.Name == "" {
			return fmt.Errorf("applications.services[%d]: cluster, namespace and name are required", i)
		}
		key := s.Cluster + "\x00" + s.Namespace + "\x00" + s.Name
		if seen[key] {
			return fmt.Errorf("applications: duplicate service %s/%s/%s", s.Cluster, s.Namespace, s.Name)
		}
		seen[key] = true
		if s.MinCount < 1 || s.For.Duration < 0 {
			return fmt.Errorf("applications service %s: min_count must be positive and for nonnegative", s.Name)
		}
		if len(s.Telemetry) == 0 {
			return fmt.Errorf("applications service %s: independent telemetry checks are required", s.Name)
		}
		checks := make(map[string]bool, len(s.Telemetry))
		for _, check := range s.Telemetry {
			if strings.TrimSpace(check.Name) == "" || strings.TrimSpace(check.Query) == "" || check.MaxAge.Duration <= 0 {
				return fmt.Errorf("applications service %s: telemetry requires name, timestamp query and positive max_age", s.Name)
			}
			if checks[check.Name] {
				return fmt.Errorf("applications service %s: duplicate telemetry check %s", s.Name, check.Name)
			}
			checks[check.Name] = true
		}
		for _, exclusion := range s.Exclusions {
			if strings.TrimSpace(exclusion.Type) == "" || strings.TrimSpace(exclusion.Reason) == "" {
				return fmt.Errorf("applications service %s: exclusions require an exact type and reason", s.Name)
			}
		}
	}
	return nil
}
