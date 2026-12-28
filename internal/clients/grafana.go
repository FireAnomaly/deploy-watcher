package clients

import (
	"context"
	"fmt"
	"time"
)

type GrafanaHealth struct {
	Database string `json:"database"`
	Version  string `json:"version"`
}

type GrafanaDatasource struct {
	ID   int    `json:"id"`
	UID  string `json:"uid"`
	Name string `json:"name"`
	Type string `json:"type"`
	URL  string `json:"url"`
}

type GrafanaAlert struct {
	Labels      map[string]string `json:"labels"`
	Annotations map[string]string `json:"annotations"`
	StartsAt    time.Time         `json:"startsAt"`
	Status      struct {
		State string `json:"state"`
	} `json:"status"`
}

type GrafanaClient struct {
	client *HTTPClient
}

func NewGrafanaClient(grafanaURL, token string, timeout time.Duration) *GrafanaClient {
	return &GrafanaClient{
		client: NewHTTPClient(grafanaURL, token, timeout),
	}
}

func (g *GrafanaClient) Health(ctx context.Context) (GrafanaHealth, error) {
	var h GrafanaHealth
	if err := g.client.GetJSON(ctx, "/api/health", &h); err != nil {
		return h, fmt.Errorf("grafana health: %w", err)
	}
	return h, nil
}

func (g *GrafanaClient) ListDatasources(ctx context.Context) ([]GrafanaDatasource, error) {
	var ds []GrafanaDatasource
	if err := g.client.GetJSON(ctx, "/api/datasources", &ds); err != nil {
		return nil, fmt.Errorf("grafana datasources: %w", err)
	}
	return ds, nil
}

func (g *GrafanaClient) ListActiveAlerts(ctx context.Context) ([]GrafanaAlert, error) {
	var alerts []GrafanaAlert
	if err := g.client.GetJSON(ctx, "/api/alertmanager/grafana/api/v2/alerts?active=true", &alerts); err != nil {
		return nil, fmt.Errorf("grafana active alerts: %w", err)
	}
	return alerts, nil
}

func (g *GrafanaClient) CreateAnnotation(ctx context.Context, text string, tags []string, at time.Time) error {
	if at.IsZero() {
		at = time.Now().UTC()
	}
	payload := map[string]any{
		"time":    at.UnixMilli(),
		"timeEnd": at.UnixMilli(),
		"tags":    tags,
		"text":    text,
	}
	return g.client.PostJSON(ctx, "/api/annotations", payload, nil)
}
