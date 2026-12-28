// Package detect finds alerts. Detectors read observability sources and report
// findings; Scanner runs them concurrently through github.com/yaitoo/async and
// notifies the caller as each detector settles.
//
// Delivery, correlation, cooldown and persistence are deliberately out of scope:
// the scanner only finds alerts and says so.
package detect

import (
	"context"
	"time"

	"github.com/yaitoo/async"

	"github.com/FireAnomaly/deploy-watcher/internal/clients"
	"github.com/FireAnomaly/deploy-watcher/internal/model"
)

// Arsenal bundles the observability clients detectors read from.
type Arsenal struct {
	Grafana    *clients.GrafanaClient
	Prometheus *clients.PrometheusClient
	Loki       *clients.LokiClient
	Tempo      *clients.TempoClient
	Pyroscope  *clients.PyroscopeClient
	Helm       *clients.HelmClient
	OpenRouter *clients.OpenRouterClient
	Telegram   *clients.TelegramClient
}

// Detector finds alerts in one observability domain. Run reports findings plus
// per-operation errors: an error must not be converted into an empty result,
// because absence of findings is only meaningful after a complete run.
type Detector interface {
	Name() string
	Run(ctx context.Context, now time.Time) ([]model.Finding, []model.WatcherError)
}

// StatusReporter is implemented by detectors that expose per-target check state,
// including targets whose health cannot be established from the data sources.
type StatusReporter interface {
	Statuses() []model.CheckStatus
}

// Detection is the complete output of one detector run.
type Detection struct {
	Detector string
	Findings []model.Finding
	Errors   []model.WatcherError
	Checks   []model.CheckStatus
	Duration time.Duration
}

// ScanResult aggregates one scan. Detections retain Scanner.Detectors order;
// detectors that did not settle before cancellation are absent.
type ScanResult struct {
	Detections []Detection
	Err        error
}

// Findings returns every alert found during the scan.
func (r ScanResult) Findings() []model.Finding {
	var findings []model.Finding
	for _, detection := range r.Detections {
		findings = append(findings, detection.Findings...)
	}
	return findings
}

// Errors returns every detector error raised during the scan.
func (r ScanResult) Errors() []model.WatcherError {
	var errors []model.WatcherError
	for _, detection := range r.Detections {
		errors = append(errors, detection.Errors...)
	}
	return errors
}

// Checks returns every explicit check status reported during the scan.
func (r ScanResult) Checks() []model.CheckStatus {
	var checks []model.CheckStatus
	for _, detection := range r.Detections {
		checks = append(checks, detection.Checks...)
	}
	return checks
}

// Completed names detectors that finished without errors. Only those scopes may
// claim that an absent incident recovered.
func (r ScanResult) Completed() []string {
	var completed []string
	for _, detection := range r.Detections {
		if len(detection.Errors) == 0 {
			completed = append(completed, detection.Detector)
		}
	}
	return completed
}

// Scanner runs detectors concurrently and reports what each one finds.
type Scanner struct {
	Detectors []Detector
	// Notify is called from detector goroutines in completion order, so it must
	// be safe for concurrent use. Nil disables streaming notifications; the
	// ScanResult still carries every settled detection.
	Notify func(Detection)
}

type settled struct {
	index     int
	detection Detection
}

// Scan starts every detector and waits for them to settle. Cancellation of ctx
// stops the wait and is reported through ScanResult.Err; detectors that settle
// afterwards are dropped.
func (s Scanner) Scan(ctx context.Context, now time.Time) ScanResult {
	if len(s.Detectors) == 0 {
		return ScanResult{}
	}

	// Buffered so a detector goroutine never blocks on its own result even when
	// the scan has already returned because ctx was cancelled.
	found := make(chan settled, len(s.Detectors))
	actions := make([]async.Action, len(s.Detectors))
	for i, detector := range s.Detectors {
		i, detector := i, detector
		actions[i] = func(ctx context.Context) error {
			started := time.Now()
			findings, errs := detector.Run(ctx, now)
			detection := Detection{
				Detector: detector.Name(),
				Findings: findings,
				Errors:   errs,
				Duration: time.Since(started),
			}
			if reporter, ok := detector.(StatusReporter); ok {
				detection.Checks = reporter.Statuses()
			}
			found <- settled{index: i, detection: detection}
			if s.Notify != nil {
				s.Notify(detection)
			}
			return nil
		}
	}

	_, err := async.NewA(actions...).Wait(ctx)
	result := ScanResult{Err: err}
	slots := make([]*Detection, len(s.Detectors))
collect:
	for {
		select {
		case item := <-found:
			detection := item.detection
			slots[item.index] = &detection
		default:
			break collect
		}
	}
	for _, detection := range slots {
		if detection != nil {
			result.Detections = append(result.Detections, *detection)
		}
	}
	return result
}
