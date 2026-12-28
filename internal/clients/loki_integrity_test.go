package clients

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestLokiLogsRejectIncompleteDecoding(t *testing.T) {
	for _, response := range []string{
		`{"status":"success","data":{"resultType":"vector","result":[]}}`,
		`{"status":"success","data":{"resultType":"streams","result":[{"stream":{},"values":"corrupt"}]}}`,
		`{"status":"success","data":{"resultType":"streams","result":[{"stream":{},"values":[["bad-timestamp","failure"]]}]}}`,
	} {
		t.Run(response, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				_, _ = w.Write([]byte(response))
			}))
			defer srv.Close()
			client := NewLokiClient("", srv.URL, "", "", time.Second)
			logs, err := client.QueryLogs(context.Background(), `{service_name="api-gateway"}`, time.Time{}, time.Time{}, 10)
			if err == nil || len(logs) != 0 {
				t.Fatalf("invalid source must not establish an empty successful scan: logs=%+v err=%v", logs, err)
			}
		})
	}
}

func TestLokiLogsAcceptStructuredMetadata(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"streams","result":[{"stream":{"service_name":"api-gateway"},"values":[["1794419200000000000","failure",{"trace_id":"abc"}]]}]}}`))
	}))
	defer srv.Close()
	client := NewLokiClient("", srv.URL, "", "", time.Second)
	logs, err := client.QueryLogs(context.Background(), `{service_name="api-gateway"}`, time.Time{}, time.Time{}, 10)
	if err != nil || len(logs) != 1 || logs[0].Line != "failure" || !logs[0].Timestamp.Equal(time.Unix(1794419200, 0)) {
		t.Fatalf("valid metadata-bearing Loki entry was lost: logs=%+v err=%v", logs, err)
	}
}
