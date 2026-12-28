package anomaly

import (
	"math"
	"sort"
	"time"
)

type Sample struct {
	Timestamp time.Time
	Value     float64
}

type SpikeConfig struct {
	CurrentWindow  time.Duration // Tail window evaluated for current activity (e.g. 10m)
	MinBaselinePts int           // Minimum valid baseline samples required (default 10)
	MinFloor       float64       // Ignore bursts below this value (eliminates sub-noise jitter)
	CritFloor      float64       // Minimum value to escalate to critical on zero-to-burst or high z-score
	ZWarn          float64       // Modified Z-score threshold for warning (e.g. 3.5)
	ZCrit          float64       // Modified Z-score threshold for critical (e.g. 6.0)
	RatioWarn      float64       // Current/Baseline ratio threshold for warning (e.g. 3.0)
	RatioCrit      float64       // Current/Baseline ratio threshold for critical (e.g. 5.0)
	ZeroEps        float64       // Baseline median <= ZeroEps treated as zero baseline
}

type SpikeResult struct {
	Triggered      bool
	NoBaseline     bool
	Level          string // "" | "warning" | "critical"
	Reason         string
	CurrentLatest  float64
	CurrentPeak    float64
	BaselineMedian float64
	BaselineP95    float64
	BaselineMAD    float64
	Ratio          float64
	ModifiedZScore float64
	ZeroToBurst    bool
	// FlatBaseline reports a baseline pinned at zero. The MAD z-score and
	// ratio degenerate to evalVal/(MinFloor*0.25) there and carry no
	// independent evidence, so callers should not present them as such.
	FlatBaseline bool
}

// DetectSpike evaluates whether the trailing CurrentWindow exhibits a sharp spike
// compared to the preceding baseline window using Median + MAD (Modified Z-score),
// burst ratio, minimum noise floor, and zero-to-burst fallback.
func DetectSpike(samples []Sample, now time.Time, cfg SpikeConfig) SpikeResult {
	if cfg.CurrentWindow <= 0 {
		cfg.CurrentWindow = 10 * time.Minute
	}
	if cfg.MinBaselinePts <= 0 {
		cfg.MinBaselinePts = 6
	}
	if cfg.ZWarn <= 0 {
		cfg.ZWarn = 3.5
	}
	if cfg.ZCrit <= 0 {
		cfg.ZCrit = 6.0
	}
	if cfg.RatioWarn <= 0 {
		cfg.RatioWarn = 3.0
	}
	if cfg.RatioCrit <= 0 {
		cfg.RatioCrit = 5.0
	}
	if cfg.CritFloor <= 0 {
		cfg.CritFloor = cfg.MinFloor * 2
	}

	cutoff := now.Add(-cfg.CurrentWindow)
	var baseline []float64
	var current []Sample
	for _, s := range samples {
		if math.IsNaN(s.Value) || math.IsInf(s.Value, 0) || s.Value < 0 {
			continue
		}
		if s.Timestamp.Before(cutoff) {
			baseline = append(baseline, s.Value)
		} else {
			current = append(current, s)
		}
	}

	if len(current) == 0 {
		return SpikeResult{}
	}
	sort.Slice(current, func(i, j int) bool {
		return current[i].Timestamp.Before(current[j].Timestamp)
	})

	curLatest := current[len(current)-1].Value
	curPeak := curLatest
	for _, s := range current {
		if s.Value > curPeak {
			curPeak = s.Value
		}
	}
	// Evaluate using a balanced value: if latest is still elevated or peak occurred inside
	// the short current window, use peak if latest hasn't dropped back to baseline, else latest.
	evalVal := curPeak
	if len(baseline) < cfg.MinBaselinePts {
		if len(baseline) == 0 && evalVal >= cfg.MinFloor && cfg.MinFloor > 0 {
			lvl := "warning"
			if evalVal >= cfg.CritFloor && cfg.CritFloor > 0 {
				lvl = "critical"
			}
			return SpikeResult{
				Triggered:     true,
				NoBaseline:    true,
				ZeroToBurst:   true,
				Level:         lvl,
				Reason:        "new series burst (no baseline)",
				CurrentLatest: curLatest,
				CurrentPeak:   curPeak,
			}
		}
		return SpikeResult{CurrentLatest: curLatest, CurrentPeak: curPeak, NoBaseline: len(baseline) == 0}
	}

	med := quantile(baseline, 0.50)
	p95 := quantile(baseline, 0.95)
	mad := medianAbsDev(baseline, med)
	flatBaseline := med <= cfg.ZeroEps && p95 <= cfg.ZeroEps

	// If the latest sample has already returned to baseline, do not fire for a
	// recovered momentary blip unless at least two trailing samples were still
	// elevated. A 10m window with a 5m step contains only two samples, so the
	// old "last two samples" check could still evaluate the old peak after
	// recovery and produce a warning for current=0.
	if curLatest <= med*1.5 {
		sustained := 0
		for i := len(current) - 1; i >= 0; i-- {
			if current[i].Value < cfg.MinFloor {
				break
			}
			sustained++
		}
		if sustained < 2 {
			evalVal = curLatest
		}
	}

	if evalVal < cfg.MinFloor {
		return SpikeResult{
			CurrentLatest:  curLatest,
			CurrentPeak:    curPeak,
			BaselineMedian: med,
			BaselineP95:    p95,
			BaselineMAD:    mad,
			FlatBaseline:   flatBaseline,
		}
	}

	// Scale factor for Modified Z-score with safe fallback when MAD == 0.
	scale := 1.4826 * mad
	if scale == 0 {
		meanAD := meanAbsDev(baseline, med)
		if meanAD > 0 {
			scale = 1.2533 * meanAD
		} else if p95 > med {
			scale = p95 - med
		} else if cfg.MinFloor > 0 {
			scale = cfg.MinFloor * 0.25
		} else {
			scale = 1e-6
		}
	}

	z := (evalVal - med) / scale
	denom := med
	if denom <= cfg.ZeroEps {
		if p95 > cfg.ZeroEps {
			denom = p95
		} else if cfg.MinFloor > 0 {
			denom = cfg.MinFloor * 0.25
		} else {
			denom = 1e-6
		}
	}
	ratio := evalVal / denom
	zeroToBurst := med <= cfg.ZeroEps && evalVal >= cfg.MinFloor && (p95 <= cfg.ZeroEps || evalVal >= p95*cfg.RatioWarn)

	res := SpikeResult{
		CurrentLatest:  curLatest,
		CurrentPeak:    curPeak,
		BaselineMedian: med,
		BaselineP95:    p95,
		BaselineMAD:    mad,
		Ratio:          ratio,
		ModifiedZScore: z,
		ZeroToBurst:    zeroToBurst,
		FlatBaseline:   flatBaseline,
	}

	switch {
	case (z >= cfg.ZCrit && ratio >= cfg.RatioCrit && evalVal >= cfg.CritFloor) ||
		(zeroToBurst && evalVal >= cfg.CritFloor && ratio >= cfg.RatioCrit):
		res.Triggered = true
		res.Level = "critical"
		if zeroToBurst {
			res.Reason = "zero-to-burst critical spike"
		} else {
			res.Reason = "critical MAD z-score and ratio burst"
		}
	case (z >= cfg.ZWarn && ratio >= cfg.RatioWarn) || zeroToBurst:
		res.Triggered = true
		res.Level = "warning"
		if zeroToBurst {
			res.Reason = "zero-to-burst spike"
		} else {
			res.Reason = "warning MAD z-score and ratio burst"
		}
	}

	return res
}

func quantile(vals []float64, q float64) float64 {
	if len(vals) == 0 {
		return 0
	}
	cp := make([]float64, len(vals))
	copy(cp, vals)
	sort.Float64s(cp)
	if q <= 0 {
		return cp[0]
	}
	if q >= 1 {
		return cp[len(cp)-1]
	}
	pos := q * float64(len(cp)-1)
	lo := int(math.Floor(pos))
	hi := int(math.Ceil(pos))
	if lo == hi {
		return cp[lo]
	}
	frac := pos - float64(lo)
	return cp[lo]*(1-frac) + cp[hi]*frac
}

func medianAbsDev(vals []float64, med float64) float64 {
	if len(vals) == 0 {
		return 0
	}
	dev := make([]float64, len(vals))
	for i, v := range vals {
		dev[i] = math.Abs(v - med)
	}
	return quantile(dev, 0.50)
}

func meanAbsDev(vals []float64, med float64) float64 {
	if len(vals) == 0 {
		return 0
	}
	sum := 0.0
	for _, v := range vals {
		sum += math.Abs(v - med)
	}
	return sum / float64(len(vals))
}
