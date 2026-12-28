package clients

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"time"
)

type Doer interface {
	Do(req *http.Request) (*http.Response, error)
}

type HTTPClient struct {
	http       Doer
	baseURL    string
	bearerAuth string
	basicUser  string
	basicPass  string
}

func NewHTTPClient(baseURL, bearerToken string, timeout time.Duration) *HTTPClient {
	if timeout <= 0 {
		timeout = 20 * time.Second
	}
	return &HTTPClient{
		http: &http.Client{
			Timeout: timeout,
		},
		baseURL:    strings.TrimRight(strings.TrimSpace(baseURL), "/"),
		bearerAuth: strings.TrimSpace(bearerToken),
	}
}

func NewHTTPClientWithDoer(baseURL, bearerToken string, doer Doer) *HTTPClient {
	return &HTTPClient{
		http:       doer,
		baseURL:    strings.TrimRight(strings.TrimSpace(baseURL), "/"),
		bearerAuth: strings.TrimSpace(bearerToken),
	}
}

func (c *HTTPClient) WithBasicAuth(user, pass string) *HTTPClient {
	cp := *c
	cp.basicUser = user
	cp.basicPass = pass
	return &cp
}

func (c *HTTPClient) BaseURL() string {
	return c.baseURL
}

func (c *HTTPClient) GetBytes(ctx context.Context, pathOrURL string, headers map[string]string) ([]byte, int, http.Header, error) {
	return c.do(ctx, http.MethodGet, pathOrURL, nil, headers)
}

func (c *HTTPClient) PostJSON(ctx context.Context, pathOrURL string, payload any, out any) error {
	var body []byte
	if payload != nil {
		var err error
		body, err = json.Marshal(payload)
		if err != nil {
			return fmt.Errorf("marshal request: %w", err)
		}
	}
	hdrs := map[string]string{"Content-Type": "application/json"}
	raw, status, _, err := c.do(ctx, http.MethodPost, pathOrURL, body, hdrs)
	if err != nil {
		return err
	}
	if status < 200 || status >= 300 {
		return fmt.Errorf("HTTP %d: %s", status, truncateSnippet(raw, 280))
	}
	if out != nil && len(raw) > 0 {
		if err := json.Unmarshal(raw, out); err != nil {
			return fmt.Errorf("decode response: %w", err)
		}
	}
	return nil
}

func (c *HTTPClient) GetJSON(ctx context.Context, pathOrURL string, out any) error {
	raw, status, _, err := c.do(ctx, http.MethodGet, pathOrURL, nil, nil)
	if err != nil {
		return err
	}
	if status < 200 || status >= 300 {
		return fmt.Errorf("HTTP %d: %s", status, truncateSnippet(raw, 280))
	}
	if out != nil {
		if err := json.Unmarshal(raw, out); err != nil {
			return fmt.Errorf("decode JSON from %s: %w (body=%s)", pathOrURL, err, truncateSnippet(raw, 180))
		}
	}
	return nil
}

func (c *HTTPClient) do(ctx context.Context, method, pathOrURL string, body []byte, headers map[string]string) ([]byte, int, http.Header, error) {
	targetURL := pathOrURL
	isFullURL := strings.HasPrefix(pathOrURL, "http://") || strings.HasPrefix(pathOrURL, "https://")
	if !isFullURL {
		if !strings.HasPrefix(pathOrURL, "/") {
			pathOrURL = "/" + pathOrURL
		}
		targetURL = c.baseURL + pathOrURL
	}

	var lastErr error
	const maxAttempts = 2
	for attempt := 0; attempt < maxAttempts; attempt++ {
		var bodyReader io.Reader
		if len(body) > 0 {
			bodyReader = bytes.NewReader(body)
		}
		req, err := http.NewRequestWithContext(ctx, method, targetURL, bodyReader)
		if err != nil {
			return nil, 0, nil, fmt.Errorf("new request %s: %w", targetURL, err)
		}
		req.Header.Set("Accept", "application/json, */*")
		req.Header.Set("User-Agent", "endministator/1.0")

		// Only send Grafana bearer token to requests targeting our configured baseURL.
		if c.bearerAuth != "" && (!isFullURL || (c.baseURL != "" && strings.HasPrefix(targetURL, c.baseURL))) {
			req.Header.Set("Authorization", "Bearer "+c.bearerAuth)
		} else if c.basicUser != "" {
			req.SetBasicAuth(c.basicUser, c.basicPass)
		}
		for k, v := range headers {
			req.Header.Set(k, v)
		}

		resp, err := c.http.Do(req)
		if err != nil {
			lastErr = err
			// A request that already consumed its full timeout is still
			// running or queued server-side; retrying it immediately only
			// duplicates that work. Callers retry on the next scan with
			// their own backoff.
			var netErr net.Error
			if ctx.Err() != nil || (errors.As(err, &netErr) && netErr.Timeout()) || attempt+1 >= maxAttempts {
				return nil, 0, nil, fmt.Errorf("%s %s: %w", method, targetURL, err)
			}
			select {
			case <-ctx.Done():
				return nil, 0, nil, ctx.Err()
			case <-time.After(250 * time.Millisecond):
			}
			continue
		}

		const maxBodyBytes = 32 << 20 // 32 MiB cap
		raw, readErr := io.ReadAll(io.LimitReader(resp.Body, maxBodyBytes))
		_ = resp.Body.Close()
		if readErr != nil {
			return nil, resp.StatusCode, resp.Header, fmt.Errorf("read response %s: %w", targetURL, readErr)
		}
		// Do not retry 5xx: on the monitoring path a 504 can mean the data
		// source is already executing an expensive range query, and an
		// immediate retry doubles that load. Watchers retry on the next scan,
		// and the connections watcher applies a longer per-signal backoff.
		return raw, resp.StatusCode, resp.Header, nil
	}
	return nil, 0, nil, lastErr
}

func truncateSnippet(raw []byte, limit int) string {
	s := strings.TrimSpace(string(raw))
	if len(s) <= limit {
		return s
	}
	return s[:limit] + "…"
}
