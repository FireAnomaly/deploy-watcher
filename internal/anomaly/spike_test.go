package anomaly

import (
	"testing"
	"time"
)

func TestDetectSpikeSteadyNoiseDoesNotTrigger(t *testing.T) {
	now := time.Unix(1794420000, 0)
	var samples []Sample
	// Simulates Calico steady 0.2 pkt/s background drops over 2 hours.
	for i := 120; i >= 0; i-- {
		val := 0.20 + float64(i%3)*0.005
		samples = append(samples, Sample{Timestamp: now.Add(-time.Duration(i) * time.Minute), Value: val})
	}
	res := DetectSpike(samples, now, SpikeConfig{
		CurrentWindow: 10 * time.Minute,
		MinFloor:      0.05,
		CritFloor:     1.0,
		ZWarn:         3.5,
		ZCrit:         6.0,
		RatioWarn:     3.0,
		RatioCrit:     5.0,
	})
	if res.Triggered {
		t.Fatalf("expected steady 0.2/s baseline NOT to trigger spike, got %+v", res)
	}
}

func TestDetectSpikeZeroToBurstTriggers(t *testing.T) {
	now := time.Unix(1794420000, 0)
	var samples []Sample
	for i := 120; i > 10; i-- {
		samples = append(samples, Sample{Timestamp: now.Add(-time.Duration(i) * time.Minute), Value: 0})
	}
	for i := 10; i >= 0; i-- {
		val := 0.0
		if i <= 3 {
			val = 18.0
		}
		samples = append(samples, Sample{Timestamp: now.Add(-time.Duration(i) * time.Minute), Value: val})
	}
	res := DetectSpike(samples, now, SpikeConfig{
		CurrentWindow: 10 * time.Minute,
		MinFloor:      3.0,
		CritFloor:     10.0,
		ZWarn:         3.5,
		ZCrit:         6.0,
		RatioWarn:     3.0,
		RatioCrit:     5.0,
	})
	if !res.Triggered || res.Level != "critical" || !res.ZeroToBurst {
		t.Fatalf("expected critical zero-to-burst spike, got %+v", res)
	}
}

func TestDetectSpikeElevatedBaselineBurstTriggersWarningAndCritical(t *testing.T) {
	now := time.Unix(1794420000, 0)
	var samples []Sample
	// Baseline TCP resets around 6/s with mild variation 5.5..6.5.
	for i := 120; i > 5; i-- {
		val := 5.8 + float64(i%5)*0.2
		samples = append(samples, Sample{Timestamp: now.Add(-time.Duration(i) * time.Minute), Value: val})
	}
	// Sudden jump to 42/s.
	for i := 5; i >= 0; i-- {
		samples = append(samples, Sample{Timestamp: now.Add(-time.Duration(i) * time.Minute), Value: 42.0})
	}
	res := DetectSpike(samples, now, SpikeConfig{
		CurrentWindow: 10 * time.Minute,
		MinFloor:      5.0,
		CritFloor:     25.0,
		ZWarn:         3.5,
		ZCrit:         6.0,
		RatioWarn:     3.0,
		RatioCrit:     5.0,
	})
	if !res.Triggered || res.Level != "critical" {
		t.Fatalf("expected critical spike on 6/s -> 42/s jump, got %+v", res)
	}
}

func TestDetectSpikeSubFloorIgnored(t *testing.T) {
	now := time.Unix(1794420000, 0)
	var samples []Sample
	for i := 60; i > 2; i-- {
		samples = append(samples, Sample{Timestamp: now.Add(-time.Duration(i) * time.Minute), Value: 0})
	}
	for i := 2; i >= 0; i-- {
		samples = append(samples, Sample{Timestamp: now.Add(-time.Duration(i) * time.Minute), Value: 0.01})
	}
	res := DetectSpike(samples, now, SpikeConfig{
		CurrentWindow: 10 * time.Minute,
		MinFloor:      1.0,
		CritFloor:     5.0,
	})
	if res.Triggered {
		t.Fatalf("expected sub-floor 0.01 to be ignored, got %+v", res)
	}
}

func TestDetectSpikeNoBaselineNewSeriesBurst(t *testing.T) {
	now := time.Unix(1794420000, 0)
	samples := []Sample{
		{Timestamp: now.Add(-4 * time.Minute), Value: 496.8},
		{Timestamp: now.Add(-2 * time.Minute), Value: 171.79},
	}
	res := DetectSpike(samples, now, SpikeConfig{
		CurrentWindow: 10 * time.Minute,
		MinFloor:      1.0,
		CritFloor:     10.0,
	})
	if !res.Triggered || !res.NoBaseline || res.Level != "critical" {
		t.Fatalf("expected critical no-baseline burst, got %+v", res)
	}
}

func TestDetectSpikeRecoveredBlipDoesNotTrigger(t *testing.T) {
	now := time.Unix(1794420000, 0)
	var samples []Sample
	for i := 120; i > 10; i-- {
		samples = append(samples, Sample{Timestamp: now.Add(-time.Duration(i) * time.Minute), Value: 0})
	}
	// The current 10m window has a 5m step: one old peak and a latest sample
	// already back at zero, exactly the public-search-betav2 false warning.
	samples = append(samples,
		Sample{Timestamp: now.Add(-9 * time.Minute), Value: 2.0},
		Sample{Timestamp: now.Add(-4 * time.Minute), Value: 0},
	)
	res := DetectSpike(samples, now, SpikeConfig{
		CurrentWindow: 10 * time.Minute,
		MinFloor:      2.0,
		CritFloor:     15.0,
		ZWarn:         3.5,
		ZCrit:         6.0,
		RatioWarn:     3.0,
		RatioCrit:     5.0,
	})
	if res.Triggered {
		t.Fatalf("recovered blip must not trigger: %+v", res)
	}
	if res.CurrentLatest != 0 || res.CurrentPeak != 2 {
		t.Fatalf("unexpected sample stats: %+v", res)
	}
}
