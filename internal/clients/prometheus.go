package clients

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/FireAnomaly/deploy-watcher/internal/anomaly"
)

type VectorSample struct {
	Metric    map[string]string
	Timestamp time.Time
	Value     float64
}

type MatrixSeries struct {
	Metric  map[string]string
	Samples []anomaly.Sample
}

type PrometheusClient struct {
	client        *HTTPClient
	apiPrefix     string
	grafanaURL    string
	datasourceUID string
}

// NewPrometheusClient targets either direct VictoriaMetrics/Prometheus URL (apiPrefix="")
// or Grafana's datasource proxy (/api/datasources/proxy/uid/<uid>).
func NewPrometheusClient(grafanaURL, directURL, datasourceUID, token string, timeout time.Duration) *PrometheusClient {
	if directURL != "" {
		return &PrometheusClient{
			client:        NewHTTPClient(directURL, "", timeout),
			apiPrefix:     "",
			grafanaURL:    strings.TrimRight(grafanaURL, "/"),
			datasourceUID: datasourceUID,
		}
	}
	return &PrometheusClient{
		client:        NewHTTPClient(grafanaURL, token, timeout),
		apiPrefix:     "/api/datasources/proxy/uid/" + url.PathEscape(datasourceUID),
		grafanaURL:    strings.TrimRight(grafanaURL, "/"),
		datasourceUID: datasourceUID,
	}
}

func NewPrometheusClientWithHTTP(httpClient *HTTPClient, apiPrefix, grafanaURL, datasourceUID string) *PrometheusClient {
	return &PrometheusClient{
		client:        httpClient,
		apiPrefix:     strings.TrimRight(apiPrefix, "/"),
		grafanaURL:    strings.TrimRight(grafanaURL, "/"),
		datasourceUID: datasourceUID,
	}
}

type promResponse struct {
	Status    string   `json:"status"`
	ErrorType string   `json:"errorType"`
	Error     string   `json:"error"`
	Data      promData `json:"data"`
}

type promData struct {
	ResultType string            `json:"resultType"`
	Result     []json.RawMessage `json:"result"`
}

type promVectorItem struct {
	Metric map[string]string `json:"metric"`
	Value  [2]any            `json:"value"`
}

type promMatrixItem struct {
	Metric map[string]string `json:"metric"`
	Values [][2]any          `json:"values"`
}

func (p *PrometheusClient) QueryInstant(ctx context.Context, expr string, at time.Time) ([]VectorSample, error) {
	q := url.Values{}
	q.Set("query", expr)
	if !at.IsZero() {
		q.Set("time", strconv.FormatFloat(float64(at.UnixNano())/1e9, 'f', 3, 64))
	}
	endpoint := fmt.Sprintf("%s/api/v1/query?%s", p.apiPrefix, q.Encode())
	var resp promResponse
	if err := p.client.GetJSON(ctx, endpoint, &resp); err != nil {
		return nil, fmt.Errorf("prom instant query: %w", err)
	}
	if resp.Status != "success" {
		return nil, fmt.Errorf("prom error (%s): %s", resp.ErrorType, resp.Error)
	}
	if resp.Data.ResultType != "vector" {
		return nil, fmt.Errorf("prom instant query: expected vector, got %q", resp.Data.ResultType)
	}
	out := make([]VectorSample, 0, len(resp.Data.Result))
	for _, raw := range resp.Data.Result {
		var item promVectorItem
		if err := json.Unmarshal(raw, &item); err != nil {
			return nil, fmt.Errorf("decode vector sample: %w", err)
		}
		ts, val, ok := parseSamplePair(item.Value)
		if !ok {
			return nil, fmt.Errorf("prom instant query: non-finite or invalid sample")
		}
		out = append(out, VectorSample{
			Metric:    item.Metric,
			Timestamp: ts,
			Value:     val,
		})
	}
	return out, nil
}

func (p *PrometheusClient) QueryRange(ctx context.Context, expr string, start, end time.Time, step time.Duration) ([]MatrixSeries, error) {
	if step <= 0 {
		step = time.Minute
	}
	q := url.Values{}
	q.Set("query", expr)
	q.Set("start", strconv.FormatFloat(float64(start.UnixNano())/1e9, 'f', 3, 64))
	q.Set("end", strconv.FormatFloat(float64(end.UnixNano())/1e9, 'f', 3, 64))
	q.Set("step", strconv.Itoa(int(math.Max(1, step.Seconds()))))

	endpoint := fmt.Sprintf("%s/api/v1/query_range?%s", p.apiPrefix, q.Encode())
	var resp promResponse
	if err := p.client.GetJSON(ctx, endpoint, &resp); err != nil {
		return nil, fmt.Errorf("prom range query: %w", err)
	}
	if resp.Status != "success" {
		return nil, fmt.Errorf("prom range error (%s): %s", resp.ErrorType, resp.Error)
	}
	out := make([]MatrixSeries, 0, len(resp.Data.Result))
	for _, raw := range resp.Data.Result {
		var item promMatrixItem
		if err := json.Unmarshal(raw, &item); err != nil {
			return nil, fmt.Errorf("decode matrix series: %w", err)
		}
		samples := make([]anomaly.Sample, 0, len(item.Values))
		for _, pair := range item.Values {
			ts, val, ok := parseSamplePair(pair)
			if !ok {
				continue
			}
			samples = append(samples, anomaly.Sample{
				Timestamp: ts,
				Value:     val,
			})
		}
		out = append(out, MatrixSeries{
			Metric:  item.Metric,
			Samples: samples,
		})
	}
	return out, nil
}

func (p *PrometheusClient) LabelValues(ctx context.Context, label string, matchers ...string) ([]string, error) {
	q := url.Values{}
	for _, m := range matchers {
		if strings.TrimSpace(m) != "" {
			q.Add("match[]", m)
		}
	}
	endpoint := fmt.Sprintf("%s/api/v1/label/%s/values", p.apiPrefix, url.PathEscape(label))
	if encoded := q.Encode(); encoded != "" {
		endpoint += "?" + encoded
	}
	var resp struct {
		Status string   `json:"status"`
		Error  string   `json:"error"`
		Data   []string `json:"data"`
	}
	if err := p.client.GetJSON(ctx, endpoint, &resp); err != nil {
		return nil, err
	}
	if resp.Status != "success" {
		return nil, fmt.Errorf("prom label values error: %s", resp.Error)
	}
	return resp.Data, nil
}

func (p *PrometheusClient) ExploreURL(expr string, lookback time.Duration) string {
	if p.grafanaURL == "" || p.datasourceUID == "" {
		return ""
	}
	if lookback <= 0 {
		lookback = time.Hour
	}
	to := time.Now().UTC()
	from := to.Add(-lookback)
	panes := map[string]any{
		"a": map[string]any{
			"datasource": p.datasourceUID,
			"queries": []map[string]any{
				{
					"refId":      "A",
					"datasource": map[string]string{"type": "prometheus", "uid": p.datasourceUID},
					"expr":       expr,
				},
			},
			"range": map[string]string{
				"from": strconv.FormatInt(from.UnixMilli(), 10),
				"to":   strconv.FormatInt(to.UnixMilli(), 10),
			},
		},
	}
	raw, _ := json.Marshal(panes)
	return fmt.Sprintf("%s/explore?schemaVersion=1&panes=%s", p.grafanaURL, url.QueryEscape(string(raw)))
}

func parseSamplePair(pair [2]any) (time.Time, float64, bool) {
	var sec float64
	switch t := pair[0].(type) {
	case float64:
		sec = t
	case string:
		v, err := strconv.ParseFloat(t, 64)
		if err != nil {
			return time.Time{}, 0, false
		}
		sec = v
	default:
		return time.Time{}, 0, false
	}
	if math.IsNaN(sec) || math.IsInf(sec, 0) {
		return time.Time{}, 0, false
	}

	var valStr string
	switch v := pair[1].(type) {
	case string:
		valStr = v
	case float64:
		return time.Unix(0, int64(sec*1e9)).UTC(), v, !math.IsNaN(v) && !math.IsInf(v, 0)
	default:
		return time.Time{}, 0, false
	}
	val, err := strconv.ParseFloat(valStr, 64)
	if err != nil || math.IsNaN(val) || math.IsInf(val, 0) {
		return time.Time{}, 0, false
	}
	return time.Unix(0, int64(sec*1e9)).UTC(), val, true
}
