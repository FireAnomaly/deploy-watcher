package clients

import (
	"context"
	"fmt"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"
)

type ProfileHotspot struct {
	Function string
	Self     int64
	Total    int64
	SelfPct  float64
}

type PyroscopeClient struct {
	client        *HTTPClient
	apiPrefix     string
	grafanaURL    string
	datasourceUID string
}

func NewPyroscopeClient(grafanaURL, directURL, datasourceUID, token string, timeout time.Duration) *PyroscopeClient {
	if directURL != "" {
		return &PyroscopeClient{
			client:        NewHTTPClient(directURL, "", timeout),
			apiPrefix:     "",
			grafanaURL:    strings.TrimRight(grafanaURL, "/"),
			datasourceUID: datasourceUID,
		}
	}
	return &PyroscopeClient{
		client:        NewHTTPClient(grafanaURL, token, timeout),
		apiPrefix:     "/api/datasources/proxy/uid/" + url.PathEscape(datasourceUID),
		grafanaURL:    strings.TrimRight(grafanaURL, "/"),
		datasourceUID: datasourceUID,
	}
}

func NewPyroscopeClientWithHTTP(httpClient *HTTPClient, apiPrefix, grafanaURL, datasourceUID string) *PyroscopeClient {
	return &PyroscopeClient{
		client:        httpClient,
		apiPrefix:     strings.TrimRight(apiPrefix, "/"),
		grafanaURL:    strings.TrimRight(grafanaURL, "/"),
		datasourceUID: datasourceUID,
	}
}

type pyroscopeRenderResp struct {
	Flamebearer struct {
		Names   []string `json:"names"`
		Levels  [][]int  `json:"levels"`
		NumTicks int64   `json:"numTicks"`
	} `json:"flamebearer"`
}

// QueryTopFunctions queries Pyroscope render endpoint and aggregates top self-time functions.
func (p *PyroscopeClient) QueryTopFunctions(ctx context.Context, profileQuery string, start, end time.Time, limit int) ([]ProfileHotspot, error) {
	if limit <= 0 {
		limit = 5
	}
	q := url.Values{}
	q.Set("query", profileQuery)
	q.Set("format", "json")
	if !start.IsZero() {
		q.Set("from", strconv.FormatInt(start.Unix(), 10))
	}
	if !end.IsZero() {
		q.Set("until", strconv.FormatInt(end.Unix(), 10))
	}
	endpoint := fmt.Sprintf("%s/pyroscope/render?%s", p.apiPrefix, q.Encode())
	var resp pyroscopeRenderResp
	if err := p.client.GetJSON(ctx, endpoint, &resp); err != nil {
		return nil, fmt.Errorf("pyroscope render: %w", err)
	}
	if resp.Flamebearer.NumTicks == 0 || len(resp.Flamebearer.Names) == 0 {
		return nil, nil
	}

	selfByIdx := make(map[int]int64)
	totalByIdx := make(map[int]int64)
	// Flamebearer encodes 4 ints per bar: [xOffset, total, self, nameIdx]
	for _, level := range resp.Flamebearer.Levels {
		for i := 0; i+3 < len(level); i += 4 {
			total := int64(level[i+1])
			self := int64(level[i+2])
			nameIdx := level[i+3]
			if nameIdx <= 0 || nameIdx >= len(resp.Flamebearer.Names) {
				continue
			}
			selfByIdx[nameIdx] += self
			totalByIdx[nameIdx] += total
		}
	}

	var out []ProfileHotspot
	for idx, self := range selfByIdx {
		if self <= 0 {
			continue
		}
		out = append(out, ProfileHotspot{
			Function: resp.Flamebearer.Names[idx],
			Self:     self,
			Total:    totalByIdx[idx],
			SelfPct:  100.0 * float64(self) / float64(resp.Flamebearer.NumTicks),
		})
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].Self > out[j].Self
	})
	if len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}
