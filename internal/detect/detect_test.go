package detect

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/FireAnomaly/deploy-watcher/internal/model"
)

type fakeDetector struct {
	name     string
	findings []model.Finding
	errs     []model.WatcherError
	checks   []model.CheckStatus
	started  chan<- string
	release  <-chan struct{}
}

func (d *fakeDetector) Name() string { return d.name }

func (d *fakeDetector) Run(_ context.Context, _ time.Time) ([]model.Finding, []model.WatcherError) {
	if d.started != nil {
		d.started <- d.name
	}
	if d.release != nil {
		<-d.release
	}
	return d.findings, d.errs
}

func (d *fakeDetector) Statuses() []model.CheckStatus { return d.checks }

func finding(detector, title string) model.Finding {
	return model.Finding{Watcher: detector, Title: title, Severity: model.SeverityWarning}
}

func TestScannerRunsDetectorsConcurrentlyInDeclaredOrder(t *testing.T) {
	started := make(chan string, 2)
	release := make(chan struct{})

	detectors := []Detector{
		&fakeDetector{name: "first", findings: []model.Finding{finding("first", "A")}, started: started, release: release},
		&fakeDetector{name: "second", findings: []model.Finding{finding("second", "B")}, started: started, release: release},
	}

	var (
		mu       sync.Mutex
		notified []string
		scanned  = make(chan ScanResult, 1)
		scanner  = Scanner{Detectors: detectors, Notify: func(d Detection) {
			mu.Lock()
			notified = append(notified, d.Detector)
			mu.Unlock()
		}}
	)

	go func() { scanned <- scanner.Scan(context.Background(), time.Now()) }()

	// Sequential execution would never reach the second detector: the first
	// blocks until the test releases it.
	for range detectors {
		select {
		case <-started:
		case <-time.After(2 * time.Second):
			close(release)
			t.Fatal("detectors did not run concurrently")
		}
	}
	close(release)

	var result ScanResult
	select {
	case result = <-scanned:
	case <-time.After(2 * time.Second):
		t.Fatal("scan did not settle")
	}
	if result.Err != nil {
		t.Fatalf("unexpected scan error: %v", result.Err)
	}
	if len(result.Detections) != 2 {
		t.Fatalf("expected 2 detections, got %+v", result.Detections)
	}
	for i, name := range []string{"first", "second"} {
		if result.Detections[i].Detector != name {
			t.Fatalf("detections lost declared order: %+v", result.Detections)
		}
		if len(result.Detections[i].Findings) != 1 {
			t.Fatalf("detection %q lost findings: %+v", name, result.Detections[i])
		}
	}
	if findings := result.Findings(); len(findings) != 2 || findings[0].Title != "A" || findings[1].Title != "B" {
		t.Fatalf("unexpected flattened alerts: %+v", findings)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(notified) != 2 {
		t.Fatalf("expected 2 notifier, got %v", notified)
	}
}

func TestScannerMarksFailingDetectorIncomplete(t *testing.T) {
	checks := []model.CheckStatus{{Watcher: "partial", State: "unknown"}}
	detectors := []Detector{
		&fakeDetector{name: "healthy", findings: []model.Finding{finding("healthy", "A")}},
		&fakeDetector{name: "partial", checks: checks, errs: []model.WatcherError{{Watcher: "partial", Stage: "query", Error: "timeout"}}},
	}

	result := Scanner{Detectors: detectors}.Scan(context.Background(), time.Now())
	if len(result.Detections) != 2 {
		t.Fatalf("expected both detectors reported, got %+v", result.Detections)
	}
	completed := result.Completed()
	if len(completed) != 1 || completed[0] != "healthy" {
		t.Fatalf("failed detector must not claim an observed scope: %v", completed)
	}
	if errors := result.Errors(); len(errors) != 1 || errors[0].Error != "timeout" {
		t.Fatalf("detector errors lost: %+v", errors)
	}
	gotChecks := result.Checks()
	if len(gotChecks) != 1 || gotChecks[0].State != "unknown" {
		t.Fatalf("check statuses lost: %+v", gotChecks)
	}
}
