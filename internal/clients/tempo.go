package clients

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"strconv"
	"strings"
	"time"
)

type TraceSummary struct {
	TraceID         string `json:"traceID"`
	RootServiceName string `json:"rootServiceName"`
	RootTraceName   string `json:"rootTraceName"`
	StartTimeNano   string `json:"startTimeUnixNano"`
	DurationMs      int64  `json:"durationMs"`
	SpanCount       int    `json:"spanCount"`
	ErrorCount      int    `json:"errorCount"`
}

type TempoClient struct {
	client        *HTTPClient
	apiPrefix     string
	grafanaURL    string
	datasourceUID string
}

func NewTempoClient(grafanaURL, directURL, datasourceUID, token string, timeout time.Duration) *TempoClient {
	if directURL != "" {
		return &TempoClient{
			client:        NewHTTPClient(directURL, "", timeout),
			apiPrefix:     "",
			grafanaURL:    strings.TrimRight(grafanaURL, "/"),
			datasourceUID: datasourceUID,
		}
	}
	return &TempoClient{
		client:        NewHTTPClient(grafanaURL, token, timeout),
		apiPrefix:     "/api/datasources/proxy/uid/" + url.PathEscape(datasourceUID),
		grafanaURL:    strings.TrimRight(grafanaURL, "/"),
		datasourceUID: datasourceUID,
	}
}

func NewTempoClientWithHTTP(httpClient *HTTPClient, apiPrefix, grafanaURL, datasourceUID string) *TempoClient {
	return &TempoClient{
		client:        httpClient,
		apiPrefix:     strings.TrimRight(apiPrefix, "/"),
		grafanaURL:    strings.TrimRight(grafanaURL, "/"),
		datasourceUID: datasourceUID,
	}
}

type tempoSearchResp struct {
	Traces []struct {
		TraceID         string `json:"traceID"`
		RootServiceName string `json:"rootServiceName"`
		RootTraceName   string `json:"rootTraceName"`
		StartTimeNano   string `json:"startTimeUnixNano"`
		DurationMs      int64  `json:"durationMs"`
		ServiceStats    map[string]struct {
			SpanCount  int `json:"spanCount"`
			ErrorCount int `json:"errorCount"`
		} `json:"serviceStats"`
	} `json:"traces"`
}

func (t *TempoClient) Search(ctx context.Context, traceQL string, start, end time.Time, limit int) ([]TraceSummary, error) {
	if limit <= 0 {
		limit = 20
	}
	q := url.Values{}
	q.Set("q", traceQL)
	q.Set("limit", strconv.Itoa(limit))
	if !start.IsZero() {
		q.Set("start", strconv.FormatInt(start.Unix(), 10))
	}
	if !end.IsZero() {
		q.Set("end", strconv.FormatInt(end.Unix(), 10))
	}
	endpoint := fmt.Sprintf("%s/api/search?%s", t.apiPrefix, q.Encode())
	var resp tempoSearchResp
	if err := t.client.GetJSON(ctx, endpoint, &resp); err != nil {
		return nil, fmt.Errorf("tempo search: %w", err)
	}
	out := make([]TraceSummary, 0, len(resp.Traces))
	for _, tr := range resp.Traces {
		spans, errs := 0, 0
		for _, st := range tr.ServiceStats {
			spans += st.SpanCount
			errs += st.ErrorCount
		}
		out = append(out, TraceSummary{
			TraceID:         tr.TraceID,
			RootServiceName: tr.RootServiceName,
			RootTraceName:   tr.RootTraceName,
			StartTimeNano:   tr.StartTimeNano,
			DurationMs:      tr.DurationMs,
			SpanCount:       spans,
			ErrorCount:      errs,
		})
	}
	return out, nil
}

func (t *TempoClient) ExploreURL(traceQLOrID string, lookback time.Duration) string {
	if t.grafanaURL == "" || t.datasourceUID == "" {
		return ""
	}
	if lookback <= 0 {
		lookback = time.Hour
	}
	to := time.Now().UTC()
	from := to.Add(-lookback)
	queryType := "traceql"
	if !strings.Contains(traceQLOrID, "{") {
		queryType = "traceId"
	}
	panes := map[string]any{
		"a": map[string]any{
			"datasource": t.datasourceUID,
			"queries": []map[string]any{
				{
					"refId":      "A",
					"datasource": map[string]string{"type": "tempo", "uid": t.datasourceUID},
					"query":      traceQLOrID,
					"queryType":  queryType,
				},
			},
			"range": map[string]string{
				"from": strconv.FormatInt(from.UnixMilli(), 10),
				"to":   strconv.FormatInt(to.UnixMilli(), 10),
			},
		},
	}
	raw, _ := json.Marshal(panes)
	return fmt.Sprintf("%s/explore?schemaVersion=1&panes=%s", t.grafanaURL, url.QueryEscape(string(raw)))
}
