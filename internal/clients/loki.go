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

type LogEntry struct {
	Timestamp time.Time
	Line      string
	Labels    map[string]string
}

type LokiClient struct {
	client        *HTTPClient
	apiPrefix     string
	grafanaURL    string
	datasourceUID string
}

func NewLokiClient(grafanaURL, directURL, datasourceUID, token string, timeout time.Duration) *LokiClient {
	if directURL != "" {
		return &LokiClient{
			client:        NewHTTPClient(directURL, "", timeout),
			apiPrefix:     "",
			grafanaURL:    strings.TrimRight(grafanaURL, "/"),
			datasourceUID: datasourceUID,
		}
	}
	return &LokiClient{
		client:        NewHTTPClient(grafanaURL, token, timeout),
		apiPrefix:     "/api/datasources/proxy/uid/" + url.PathEscape(datasourceUID),
		grafanaURL:    strings.TrimRight(grafanaURL, "/"),
		datasourceUID: datasourceUID,
	}
}

func NewLokiClientWithHTTP(httpClient *HTTPClient, apiPrefix, grafanaURL, datasourceUID string) *LokiClient {
	return &LokiClient{
		client:        httpClient,
		apiPrefix:     strings.TrimRight(apiPrefix, "/"),
		grafanaURL:    strings.TrimRight(grafanaURL, "/"),
		datasourceUID: datasourceUID,
	}
}

type lokiResponse struct {
	Status string `json:"status"`
	Data   struct {
		ResultType string            `json:"resultType"`
		Result     []json.RawMessage `json:"result"`
	} `json:"data"`
}

type lokiStreamItem struct {
	Stream map[string]string `json:"stream"`
	Values [][2]string       `json:"values"`
}

func (l *LokiClient) QueryLogs(ctx context.Context, logql string, start, end time.Time, limit int) ([]LogEntry, error) {
	if limit <= 0 {
		limit = 50
	}
	q := url.Values{}
	q.Set("query", logql)
	q.Set("limit", strconv.Itoa(limit))
	q.Set("direction", "backward")
	if !start.IsZero() {
		q.Set("start", strconv.FormatInt(start.UnixNano(), 10))
	}
	if !end.IsZero() {
		q.Set("end", strconv.FormatInt(end.UnixNano(), 10))
	}
	endpoint := fmt.Sprintf("%s/loki/api/v1/query_range?%s", l.apiPrefix, q.Encode())
	var resp lokiResponse
	if err := l.client.GetJSON(ctx, endpoint, &resp); err != nil {
		return nil, fmt.Errorf("loki query_range: %w", err)
	}
	if resp.Status != "success" {
		return nil, fmt.Errorf("loki error status: %s", resp.Status)
	}
	if resp.Data.ResultType != "streams" {
		return nil, fmt.Errorf("loki query_range: expected streams, got %q", resp.Data.ResultType)
	}
	var entries []LogEntry
	for _, raw := range resp.Data.Result {
		var item lokiStreamItem
		if err := json.Unmarshal(raw, &item); err != nil {
			return nil, fmt.Errorf("loki query_range: invalid stream: %w", err)
		}
		for _, pair := range item.Values {
			ns, err := strconv.ParseInt(pair[0], 10, 64)
			if err != nil {
				return nil, fmt.Errorf("loki query_range: invalid timestamp: %w", err)
			}
			ts := time.Unix(0, ns).UTC()
			entries = append(entries, LogEntry{
				Timestamp: ts,
				Line:      pair[1],
				Labels:    item.Stream,
			})
		}
	}
	return entries, nil
}

func (l *LokiClient) QueryMetricInstant(ctx context.Context, logql string, at time.Time) ([]VectorSample, error) {
	q := url.Values{}
	q.Set("query", logql)
	if !at.IsZero() {
		q.Set("time", strconv.FormatInt(at.UnixNano(), 10))
	}
	endpoint := fmt.Sprintf("%s/loki/api/v1/query?%s", l.apiPrefix, q.Encode())
	var resp lokiResponse
	if err := l.client.GetJSON(ctx, endpoint, &resp); err != nil {
		return nil, fmt.Errorf("loki instant query: %w", err)
	}
	if resp.Status != "success" {
		return nil, fmt.Errorf("loki error status: %s", resp.Status)
	}
	var out []VectorSample
	for _, raw := range resp.Data.Result {
		var item promVectorItem
		if err := json.Unmarshal(raw, &item); err != nil {
			continue
		}
		ts, val, ok := parseSamplePair(item.Value)
		if !ok {
			continue
		}
		out = append(out, VectorSample{
			Metric:    item.Metric,
			Timestamp: ts,
			Value:     val,
		})
	}
	return out, nil
}

func (l *LokiClient) ExploreURL(logql string, lookback time.Duration) string {
	if l.grafanaURL == "" || l.datasourceUID == "" {
		return ""
	}
	if lookback <= 0 {
		lookback = time.Hour
	}
	to := time.Now().UTC()
	from := to.Add(-lookback)
	panes := map[string]any{
		"a": map[string]any{
			"datasource": l.datasourceUID,
			"queries": []map[string]any{
				{
					"refId":      "A",
					"datasource": map[string]string{"type": "loki", "uid": l.datasourceUID},
					"expr":       logql,
				},
			},
			"range": map[string]string{
				"from": strconv.FormatInt(from.UnixMilli(), 10),
				"to":   strconv.FormatInt(to.UnixMilli(), 10),
			},
		},
	}
	raw, _ := json.Marshal(panes)
	return fmt.Sprintf("%s/explore?schemaVersion=1&panes=%s", l.grafanaURL, url.QueryEscape(string(raw)))
}
