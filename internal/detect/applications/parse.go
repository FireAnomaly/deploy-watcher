package applications

import (
	"encoding/json"
	"net/url"
	"regexp"
	"strconv"
	"strings"

	"github.com/FireAnomaly/deploy-watcher/internal/clients"
	"github.com/FireAnomaly/deploy-watcher/internal/model"
)

// Source messages participate only in a sanitized hash when no explicit class
// exists. Exported diagnostics are constructed from this allowlist, never from
// a JSON dump or a message that can embed arbitrary bodies and personal data.
type ParsedEntry struct {
	ErrorType  string
	Signature  string
	Diagnostic string
	TraceID    string
	Fields     map[string]string
}

// ParseLogEntry normalizes a single log line into a PII-safe error family.
func ParseLogEntry(line string) ParsedEntry {
	p := parseEntry(line)
	return ParsedEntry{
		ErrorType:  p.errorType,
		Signature:  p.signature,
		Diagnostic: p.diagnostic,
		TraceID:    p.traceID,
		Fields:     p.fields,
	}
}

type parsedEntry struct {
	errorType  string
	signature  string
	diagnostic string
	traceID    string
	fields     map[string]string
}

var (
	typePattern        = regexp.MustCompile(`^[a-z_][a-z0-9_.-]{0,95}$`)
	symbolPattern      = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_.]{0,95}$`)
	tracePattern       = regexp.MustCompile(`^(?:[a-fA-F0-9]{16}|[a-fA-F0-9]{32})$`)
	grpcCodePattern    = regexp.MustCompile(`(?i)(?:^\s*[0-9]+\s+([A-Z_]+):|\brpc error:\s*code\s*=\s*([A-Z_]+))`)
	classPattern       = regexp.MustCompile(`(?i)^\s*([a-z_][a-z0-9_.]*(?:error|exception))\b`)
	uuidPattern        = regexp.MustCompile(`(?i)\b[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\b`)
	longIDPattern      = regexp.MustCompile(`\b[A-Za-z0-9_-]{16,}\b`)
	digitsPattern      = regexp.MustCompile(`[0-9]+`)
	timestampPattern   = regexp.MustCompile(`\b[0-9]{4}-[0-9]{2}-[0-9]{2}[T ][0-9:.+-]+Z?\b`)
	volatilePattern    = regexp.MustCompile(`(?i)\b(?:trace[_-]?id|span[_-]?id|pod|timestamp|time|user[_-]?id|customer[_-]?id|account[_-]?id|session[_-]?id|request[_-]?id)\s*[:=]\s*(?:"[^"]*"|'[^']*'|[^\s,;]+)`)
	queryPattern       = regexp.MustCompile(`\?[^\s"'<>]*`)
	quotedPattern      = regexp.MustCompile(`"[^"]*"|'[^']*'`)
	pathSegmentPattern = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9_.-]{0,63}$`)
)

func parseEntry(line string) parsedEntry {
	// Bound work even for an unexpectedly large log event. No truncation of a
	// message can accidentally turn the diagnostic into raw JSON.
	if len(line) > 65536 {
		line = line[:65536]
	}
	var obj map[string]any
	_ = json.Unmarshal([]byte(line), &obj)
	message := field(obj, "error.message", "err.message", "exception.message", "error", "err", "message", "msg")
	if message == "" {
		if obj == nil {
			message = line
		} else {
			message = "application error"
		}
	}
	message = clients.RedactTelemetry(message)
	errorType := normalizeType(field(obj, "error.type", "error_type", "err.type", "exception.type", "error.name"))
	code := normalizeCode(field(obj, "error.code", "error_code", "grpc.code", "rpc.grpc.status_code"))
	if errorType == "" {
		errorType = code
	}
	if errorType == "" {
		if match := grpcCodePattern.FindStringSubmatch(message); match != nil {
			errorType = normalizeType(match[1] + match[2])
		} else if match := classPattern.FindStringSubmatch(message); match != nil {
			errorType = normalizeType(match[1])
		} else if strings.Contains(strings.ToLower(message), "context canceled") || strings.Contains(strings.ToLower(message), "context cancelled") {
			errorType = "context.canceled"
		} else if strings.Contains(strings.ToLower(message), "context deadline exceeded") {
			errorType = "context.deadline_exceeded"
		}
	}
	fields := make(map[string]string)
	method := strings.ToUpper(field(obj, "http.request.method", "http.method", "http_method", "method", "req.method", "request.method"))
	switch method {
	case "GET", "HEAD", "POST", "PUT", "PATCH", "DELETE", "CONNECT", "OPTIONS", "TRACE":
		fields["http_method"] = method
	}
	route := normalizeRoute(field(obj, "http.route", "http.target", "http.path", "url.path", "http.url", "url", "path", "req.url", "request.url", "request.path"))
	if route != "" {
		fields["http_route"] = route
	}
	status := field(obj, "http.response.status_code", "http.status_code", "http.status", "statusCode", "status_code", "status", "res.statusCode", "response.status_code")
	if n, err := strconv.Atoi(status); err == nil && n >= 100 && n <= 599 {
		fields["http_status"] = strconv.Itoa(n)
	}
	for _, spec := range []struct {
		name string
		keys []string
	}{
		{"grpc_service", []string{"grpc.service", "grpc_service", "rpc.service"}},
		{"grpc_method", []string{"grpc.method", "grpc_method", "rpc.method"}},
	} {
		value := clients.RedactTelemetry(field(obj, spec.keys...))
		if symbolPattern.MatchString(value) {
			fields[spec.name] = value
		}
	}
	if code != "" {
		fields["error_code"] = code
	}
	trace := field(obj, "trace_id", "traceId", "traceID", "trace.id", "trace")
	if !tracePattern.MatchString(trace) || strings.Trim(trace, "0") == "" {
		trace = ""
	}
	trace = strings.ToLower(trace)
	identity := errorType
	if errorType == "" {
		errorType = "unclassified"
		identity = "message/" + model.ComputeFingerprint(normalizeMessage(message))
	}
	parts := []string{identity}
	diagnostic := "type=" + errorType
	for _, key := range []string{"error_code", "http_method", "http_route", "http_status", "grpc_service", "grpc_method"} {
		parts = append(parts, key, fields[key])
		if fields[key] != "" {
			diagnostic += " " + key + "=" + fields[key]
		}
	}
	if errorType == "unclassified" {
		// A bounded opaque diagnostic is intentionally less descriptive than a
		// raw fallback line: free-form logs have no reliable PII boundary.
		diagnostic += " signature=" + model.ComputeFingerprint(normalizeMessage(message))
	}
	return parsedEntry{errorType: errorType, signature: model.ComputeFingerprint(parts...), diagnostic: diagnostic, traceID: trace, fields: fields}
}

func field(obj map[string]any, keys ...string) string {
	for _, key := range keys {
		value, ok := obj[key]
		if !ok {
			var current any = obj
			for _, part := range strings.Split(key, ".") {
				m, isMap := current.(map[string]any)
				if !isMap {
					current = nil
					break
				}
				current = m[part]
			}
			value = current
		}
		switch v := value.(type) {
		case string:
			if strings.TrimSpace(v) != "" {
				return strings.TrimSpace(v)
			}
		case float64:
			return strconv.FormatFloat(v, 'f', -1, 64)
		case json.Number:
			return string(v)
		}
	}
	return ""
}

func normalizeType(value string) string {
	value = strings.ToLower(strings.TrimSpace(clients.RedactTelemetry(value)))
	if !typePattern.MatchString(value) {
		return ""
	}
	return value
}

func normalizeCode(value string) string {
	value = strings.TrimSpace(clients.RedactTelemetry(value))
	if len(value) <= 3 && allDigits(value) {
		return "code_" + value
	}
	return normalizeType(value)
}

func normalizeMessage(value string) string {
	value = strings.ToLower(clients.RedactTelemetry(value))
	value = timestampPattern.ReplaceAllString(value, "<time>")
	value = volatilePattern.ReplaceAllString(value, "<metadata>")
	value = queryPattern.ReplaceAllString(value, "")
	value = uuidPattern.ReplaceAllString(value, "<id>")
	value = longIDPattern.ReplaceAllStringFunc(value, func(token string) string {
		if variableID(token) {
			return "<id>"
		}
		return token
	})
	value = quotedPattern.ReplaceAllString(value, "<value>")
	value = digitsPattern.ReplaceAllString(value, "<n>")
	return strings.Join(strings.Fields(value), " ")
}

func normalizeRoute(value string) string {
	if value == "" {
		return ""
	}
	// Parse before redacting: URL userinfo and query values never reach output.
	u, err := url.Parse(value)
	if err != nil {
		return ""
	}
	path := u.Path
	if !strings.HasPrefix(path, "/") || len(path) > 1024 {
		return ""
	}
	path = clients.RedactTelemetry(path)
	segments := strings.Split(path, "/")
	personalID := false
	for i, segment := range segments {
		if segment == "" {
			continue
		}
		original := strings.ToLower(segment)
		switch {
		case personalID, allDigits(segment), strings.HasPrefix(segment, ":"), strings.HasPrefix(segment, "{"), strings.Contains(segment, "[REDACTED]"), uuidPattern.MatchString(segment), variableID(segment):
			segments[i] = ":id"
		case !pathSegmentPattern.MatchString(segment):
			// Preserve distinct unusual/static routes without exporting their
			// potentially personal path segments.
			segments[i] = ":segment-" + model.ComputeFingerprint(segment)
		}
		personalID = false
		switch original {
		case "user", "users", "account", "accounts", "customer", "customers", "member", "members", "profile", "profiles", "session", "sessions":
			personalID = true
		}
	}
	return strings.Join(segments, "/")
}

func allDigits(value string) bool {
	if value == "" {
		return false
	}
	for _, c := range value {
		if c < '0' || c > '9' {
			return false
		}
	}
	return true
}

func variableID(value string) bool {
	if len(value) < 16 {
		return false
	}
	letter, digit, hex := false, false, true
	for _, c := range value {
		if c >= '0' && c <= '9' {
			digit = true
			continue
		}
		if c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' {
			letter = true
		}
		if !(c >= 'a' && c <= 'f' || c >= 'A' && c <= 'F') {
			hex = false
		}
	}
	return hex || letter && digit
}
