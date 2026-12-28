package infra

import (
	"fmt"
	"testing"

	"github.com/FireAnomaly/deploy-watcher/internal/clients"
)

func TestLokiServiceFilter(t *testing.T) {
	samples := []clients.VectorSample{
		{Metric: map[string]string{"service_name": "web.bff"}},
		{Metric: map[string]string{"service_name": "web.bff"}},
		{Metric: map[string]string{"service_name": "kafka-1"}},
		{Metric: map[string]string{"service_name": ""}},
		{Metric: map[string]string{}},
	}
	if got, want := lokiServiceFilter(samples), `kafka-1|web\.bff`; got != want {
		t.Fatalf("filter = %q, want %q", got, want)
	}
	if got := lokiServiceFilter(nil); got != "" {
		t.Fatalf("empty input filter = %q, want empty", got)
	}

	many := make([]clients.VectorSample, 65)
	for i := range many {
		many[i].Metric = map[string]string{"service_name": fmt.Sprintf("svc-%02d", i)}
	}
	if got := lokiServiceFilter(many); got != "" {
		t.Fatalf("oversized filter = %q, want empty", got)
	}
}
