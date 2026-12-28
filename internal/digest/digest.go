// Package digest assembles the scheduled infrastructure and error-log summary.
// A digest is independent of incident cooldown and reports an unknown log
// aggregate as an error, never as the absence of errors.
package digest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"html"
	"log"
	"math"
	"regexp"
	"sort"
	"strings"
	"time"

	"github.com/FireAnomaly/deploy-watcher/internal/clients"
	"github.com/FireAnomaly/deploy-watcher/internal/config"
	"github.com/FireAnomaly/deploy-watcher/internal/model"
	"github.com/FireAnomaly/deploy-watcher/internal/notify"
)

// LogGroup is one aggregated Loki stream group for level=error.
type LogGroup struct {
	Namespace string
	Service   string
	Count     float64
}

// LogSample is one error line selected for the OpenRouter digest analysis.
type LogSample struct {
	Timestamp time.Time
	Namespace string
	Service   string
	Line      string
}

// Summary is one digest snapshot: the latest scan plus the log aggregate.
type Summary struct {
	GeneratedAt    time.Time
	Interval       time.Duration
	Cluster        string
	Lookback       time.Duration
	Report         model.Report
	LogGroups      []LogGroup
	LogTotal       float64
	LogHidden      int
	LogQuery       string
	LogError       string
	LogSampleError string
	LogSamples     []LogSample
	ExploreURL     string
	AISummary      string
	AIError        string
}

// Collect builds a single-cluster digest summary. The caller passes a report
// already scoped to cluster; the Loki aggregate uses the same cluster label.
func Collect(ctx context.Context, cfg config.Config, loki *clients.LokiClient, report model.Report, cluster string, now time.Time) Summary {
	if now.IsZero() {
		now = time.Now().UTC()
	}
	lookback := cfg.Digest.Lookback.Duration
	if lookback <= 0 {
		lookback = time.Hour
	}
	cluster = strings.TrimSpace(cluster)
	if cluster == "" {
		cluster = "production"
	}
	s := Summary{
		GeneratedAt: now,
		Interval:    cfg.Digest.Interval.Duration,
		Cluster:     cluster,
		Lookback:    lookback,
		Report:      report,
		LogQuery: fmt.Sprintf(
			`sum by (namespace, service_name) (count_over_time({cluster=%q, level=~"(?i)error"} [%s]))`,
			cluster, lokiRange(lookback),
		),
	}
	if loki == nil {
		s.LogError = "Loki client unavailable"
		return s
	}
	// The count query is a metric aggregate; the Explore link must open log
	// lines, so it uses the bare stream selector instead.
	s.ExploreURL = loki.ExploreURL(fmt.Sprintf(`{cluster=%q, level=~"(?i)error"}`, cluster), lookback)
	vec, err := loki.QueryMetricInstant(ctx, s.LogQuery, now)
	if err != nil {
		s.LogError = err.Error()
		return s
	}
	for _, sample := range vec {
		if sample.Value <= 0 || math.IsNaN(sample.Value) || math.IsInf(sample.Value, 0) {
			continue
		}
		s.LogGroups = append(s.LogGroups, LogGroup{
			Namespace: sample.Metric["namespace"],
			Service:   sample.Metric["service_name"],
			Count:     sample.Value,
		})
		s.LogTotal += sample.Value
	}
	sort.Slice(s.LogGroups, func(i, j int) bool {
		if s.LogGroups[i].Count != s.LogGroups[j].Count {
			return s.LogGroups[i].Count > s.LogGroups[j].Count
		}
		if s.LogGroups[i].Namespace != s.LogGroups[j].Namespace {
			return s.LogGroups[i].Namespace < s.LogGroups[j].Namespace
		}
		return s.LogGroups[i].Service < s.LogGroups[j].Service
	})
	maxGroups := cfg.Digest.MaxGroups
	if maxGroups <= 0 {
		maxGroups = 20
	}
	if len(s.LogGroups) > maxGroups {
		s.LogHidden = len(s.LogGroups) - maxGroups
		s.LogGroups = s.LogGroups[:maxGroups]
	}
	return s
}

// CollectSamples queries the top error groups for representative lines. It is
// opt-in: only called when digest.include_log_samples is enabled and an
// OpenRouter client is configured. Query failures remain visible through the
// returned error so the analysis does not treat missing texts as absence.
func CollectSamples(ctx context.Context, cfg config.Config, loki *clients.LokiClient, summary Summary) ([]LogSample, string) {
	if loki == nil || !cfg.Digest.IncludeLogSamples || len(summary.LogGroups) == 0 {
		return nil, ""
	}
	groupLimit := cfg.Digest.SampleGroups
	if groupLimit <= 0 {
		groupLimit = 5
	}
	perGroup := cfg.Digest.SamplesPerGroup
	if perGroup <= 0 {
		perGroup = 2
	}
	const maxSamples = 20
	if groupLimit > len(summary.LogGroups) {
		groupLimit = len(summary.LogGroups)
	}
	var samples []LogSample
	var failures []string
	for _, group := range summary.LogGroups[:groupLimit] {
		if len(samples) >= maxSamples {
			break
		}
		selector := fmt.Sprintf(`{cluster=%q, level=~"(?i)error"`, summary.Cluster)
		if group.Namespace != "" {
			selector += fmt.Sprintf(`, namespace=%q`, group.Namespace)
		}
		if group.Service != "" {
			selector += fmt.Sprintf(`, service_name=%q`, group.Service)
		}
		selector += "}"
		limit := perGroup
		if remaining := maxSamples - len(samples); limit > remaining {
			limit = remaining
		}
		entries, err := loki.QueryLogs(ctx, selector, summary.GeneratedAt.Add(-summary.Lookback), summary.GeneratedAt, limit)
		if err != nil {
			failures = append(failures, groupLabel(group)+": "+err.Error())
			continue
		}
		for _, entry := range entries {
			samples = append(samples, LogSample{
				Timestamp: entry.Timestamp,
				Namespace: group.Namespace,
				Service:   group.Service,
				Line:      truncate(entry.Line, 600),
			})
		}
	}
	sort.Slice(samples, func(i, j int) bool {
		return samples[i].Timestamp.Before(samples[j].Timestamp)
	})
	return samples, strings.Join(failures, "; ")
}

// Send delivers one rich message per configured digest cluster. Production and
// dev are reported separately: each message carries only that cluster's
// incidents/checks, its Loki error aggregate and its own AI analysis.
func Send(ctx context.Context, cfg config.Config, loki *clients.LokiClient, tg *clients.TelegramClient, ai *clients.OpenRouterClient, report model.Report, now time.Time) error {
	if tg == nil || !tg.ConfiguredForPush(cfg.Telegram.ChatID) {
		return fmt.Errorf("telegram push is not configured")
	}
	if len(cfg.Digest.Clusters) == 0 {
		return fmt.Errorf("digest.clusters is empty")
	}
	threadID := strings.TrimSpace(cfg.Digest.ThreadID)
	if threadID == "" {
		threadID = cfg.Telegram.ThreadID
	}
	var sendErrs []error
	for _, cluster := range cfg.Digest.Clusters {
		cluster = strings.TrimSpace(cluster)
		if cluster == "" {
			continue
		}
		scoped := scopeReport(report, cluster)
		summary := Collect(ctx, cfg, loki, scoped, cluster, now)
		var samples []LogSample
		if cfg.Digest.IncludeLogSamples {
			samples, summary.LogSampleError = CollectSamples(ctx, cfg, loki, summary)
		}
		summary.LogSamples = samples
		if summary.LogSampleError != "" {
			log.Printf("digest %s: log sample collection failed: %s", cluster, summary.LogSampleError)
		}
		if ai != nil {
			analysis, err := ai.AnalyzeDigest(ctx, scoped, cluster, summary.Lookback, summary.LogTotal,
				toClientGroups(summary.LogGroups), toClientSamples(samples), summary.LogSampleError)
			if err != nil {
				summary.AIError = err.Error()
				log.Printf("digest %s: openrouter analysis failed: %v", cluster, err)
			} else {
				summary.AISummary = strings.TrimSpace(analysis)
				log.Printf("digest %s: openrouter analysis ready (%d chars)", cluster, len(summary.AISummary))
			}
		}
		classic := RenderTelegram(summary)
		rich := strings.ReplaceAll(classic, "\n", "<br>")
		if err := tg.SendAlert(ctx, cfg.Telegram.ChatID, threadID, rich, classic, notify.AlertKeyboard(scoped.Incidents)); err != nil {
			sendErrs = append(sendErrs, fmt.Errorf("cluster %s: %w", cluster, err))
		}
	}
	return errors.Join(sendErrs...)
}

// scopeReport keeps only one cluster's incidents and checks. Watcher errors
// are global and stay visible in every cluster report; they describe collection
// completeness, not another cluster's failure.
func scopeReport(report model.Report, cluster string) model.Report {
	scoped := report
	scoped.Clusters = []string{cluster}
	scoped.Findings = nil
	scoped.Incidents = nil
	scoped.Checks = nil
	scoped.Stats = model.ReportStats{}
	for _, finding := range report.Findings {
		if finding.Cluster == cluster {
			scoped.Findings = append(scoped.Findings, finding)
		}
	}
	for _, incident := range report.Incidents {
		if incident.Cluster != cluster {
			continue
		}
		scoped.Incidents = append(scoped.Incidents, incident)
		switch incident.Severity {
		case model.SeverityCritical:
			scoped.Stats.CriticalCount++
		case model.SeverityWarning:
			scoped.Stats.WarningCount++
		case model.SeverityInfo:
			scoped.Stats.InfoCount++
		}
	}
	for _, check := range report.Checks {
		if check.Cluster == cluster {
			scoped.Checks = append(scoped.Checks, check)
		}
	}
	scoped.Stats.TotalFindings = len(scoped.Findings)
	scoped.Stats.TotalIncidents = len(scoped.Incidents)
	scoped.Stats.WatcherErrors = len(scoped.Errors)
	return scoped
}

// RenderTelegram renders the digest in Telegram HTML.
func RenderTelegram(s Summary) string {
	var b strings.Builder
	fmt.Fprintf(&b, "🗒 <b>Endministator · Сводка · %s</b>\n", html.EscapeString(s.Cluster))
	clusters := strings.Join(s.Report.Clusters, ", ")
	if clusters == "" {
		clusters = s.Cluster
	}
	fmt.Fprintf(&b, "Скан: %s UTC | кластеры: <code>%s</code>\n",
		s.GeneratedAt.UTC().Format("15:04"), html.EscapeString(clusters))
	fmt.Fprintf(&b, "Логи: <code>cluster=%s</code>, <code>level=error</code> (без учёта регистра), окно <code>%s</code>\n",
		html.EscapeString(s.Cluster), humanizeDuration(s.Lookback))

	b.WriteString("\n<b>Инфраструктура</b>\n")
	stats := s.Report.Stats
	fmt.Fprintf(&b, "Инциденты: <b>%d</b> (🔴 %d · 🟠 %d · ℹ️ %d)\n",
		stats.TotalIncidents, stats.CriticalCount, stats.WarningCount, stats.InfoCount)
	if len(s.Report.Checks) > 0 {
		var healthy, firing, unknown, shadow int
		for _, check := range s.Report.Checks {
			switch check.State {
			case "healthy":
				healthy++
			case "firing":
				firing++
			case "unknown":
				unknown++
			}
			if check.Shadow {
				shadow++
			}
		}
		fmt.Fprintf(&b, "Проверки: %d healthy · %d firing · %d unknown", healthy, firing, unknown)
		if shadow > 0 {
			fmt.Fprintf(&b, " · shadow %d", shadow)
		}
		b.WriteByte('\n')
	}
	if len(s.Report.Incidents) == 0 {
		b.WriteString("✅ Активных инцидентов нет.\n")
	} else {
		const maxIncidents = 15
		for i, inc := range s.Report.Incidents {
			if i >= maxIncidents {
				fmt.Fprintf(&b, "… ещё %d инцидентов\n", len(s.Report.Incidents)-maxIncidents)
				break
			}
			fmt.Fprintf(&b, "%s <b>%s</b>", severityBadge(inc.Severity), html.EscapeString(truncate(inc.Title, 180)))
			if inc.Cluster != "" {
				fmt.Fprintf(&b, " · <code>%s</code>", html.EscapeString(inc.Cluster))
			}
			if inc.RootCause.Maintenance {
				b.WriteString(" · <i>maintenance</i>")
			}
			b.WriteByte('\n')
			if inc.Summary != "" {
				fmt.Fprintf(&b, "   %s\n", html.EscapeString(truncate(inc.Summary, 220)))
			}
		}
	}

	b.WriteString("\n<b>Ошибки в логах</b>\n")
	switch {
	case s.LogError != "":
		fmt.Fprintf(&b, "⚠️ Не удалось получить агрегат: <code>%s</code>\n", html.EscapeString(truncate(s.LogError, 300)))
		b.WriteString("<i>Ошибка источника означает неизвестность, а не отсутствие ошибок.</i>\n")
	case s.LogTotal <= 0:
		b.WriteString("✅ За окно ошибок <code>level=error</code> не найдено.\n")
	default:
		fmt.Fprintf(&b, "Всего: <b>%s</b>\n", formatCount(s.LogTotal))
		writeLogSamples(&b, s)
		if len(s.LogGroups) > 0 {
			b.WriteString("<b>По сервисам:</b>\n")
		}
		for _, group := range s.LogGroups {
			fmt.Fprintf(&b, "• <code>%s</code> — %s\n", html.EscapeString(groupLabel(group)), formatCount(group.Count))
		}
		if s.LogHidden > 0 {
			fmt.Fprintf(&b, "… ещё %d групп\n", s.LogHidden)
		}
		if s.ExploreURL != "" {
			fmt.Fprintf(&b, "<a href=\"%s\">Открыть логи в Grafana</a>\n", html.EscapeString(s.ExploreURL))
		}
	}
	if s.AISummary != "" {
		fmt.Fprintf(&b, "\n🤖 <b>AI-разбор:</b>\n%s\n", formatAIText(s.AISummary))
	} else if s.AIError != "" {
		fmt.Fprintf(&b, "\n🤖 <i>AI-разбор недоступен: %s</i>\n", html.EscapeString(truncate(s.AIError, 300)))
	}
	if len(s.Report.Errors) > 0 {
		b.WriteString("\n⚠️ <b>Ошибки сбора:</b>\n")
		const maxErrors = 3
		for i, err := range s.Report.Errors {
			if i >= maxErrors {
				fmt.Fprintf(&b, "… ещё %d ошибок\n", len(s.Report.Errors)-maxErrors)
				break
			}
			fmt.Fprintf(&b, "• <code>%s/%s</code>: %s\n",
				html.EscapeString(err.Watcher), html.EscapeString(err.Stage), html.EscapeString(truncate(err.Error, 200)))
		}
	}
	return strings.TrimRight(b.String(), "\n")
}

func writeLogSamples(b *strings.Builder, s Summary) {
	if len(s.LogSamples) == 0 {
		if s.LogSampleError != "" {
			fmt.Fprintf(b, "⚠️ Тексты ошибок Loki: %s\n", html.EscapeString(truncate(s.LogSampleError, 300)))
		}
		return
	}
	const maxLines = 10
	start := max(0, len(s.LogSamples)-maxLines)
	b.WriteString("\n<b>Последние ошибки:</b>\n")
	for i := len(s.LogSamples) - 1; i >= start; i-- {
		sample := s.LogSamples[i]
		line := compactLogLine(sample.Line)
		fmt.Fprintf(b, "• <code>%s</code> <b>%s</b>: %s\n",
			sample.Timestamp.UTC().Format("15:04:05"),
			html.EscapeString(groupLabel(LogGroup{Namespace: sample.Namespace, Service: sample.Service})),
			html.EscapeString(truncateRunes(line, 350)))
	}
	if len(s.LogSamples) > maxLines {
		fmt.Fprintf(b, "… ещё %d строк\n", len(s.LogSamples)-maxLines)
	}
	if s.LogSampleError != "" {
		fmt.Fprintf(b, "⚠️ Тексты ошибок Loki: %s\n", html.EscapeString(truncate(s.LogSampleError, 300)))
	}
}

func toClientGroups(groups []LogGroup) []clients.DigestLogGroup {
	out := make([]clients.DigestLogGroup, 0, len(groups))
	for _, group := range groups {
		out = append(out, clients.DigestLogGroup{Namespace: group.Namespace, Service: group.Service, Count: group.Count})
	}
	return out
}

func toClientSamples(samples []LogSample) []clients.DigestLogSample {
	out := make([]clients.DigestLogSample, 0, len(samples))
	for _, sample := range samples {
		out = append(out, clients.DigestLogSample{
			Timestamp: sample.Timestamp,
			Namespace: sample.Namespace,
			Service:   sample.Service,
			Line:      sample.Line,
		})
	}
	return out
}

func groupLabel(group LogGroup) string {
	switch {
	case group.Namespace != "" && group.Service != "":
		return group.Namespace + "/" + group.Service
	case group.Namespace != "":
		return group.Namespace
	case group.Service != "":
		return group.Service
	default:
		return "(без namespace/service)"
	}
}

func severityBadge(sev model.Severity) string {
	switch sev {
	case model.SeverityCritical:
		return "🔴"
	case model.SeverityWarning:
		return "🟠"
	default:
		return "ℹ️"
	}
}

var (
	aiBoldPattern = regexp.MustCompile(`\*\*([^*\n]+)\*\*`)
	aiCodePattern = regexp.MustCompile("`([^`\n]+)`")
)

// formatAIText converts the small Markdown subset the model commonly emits into
// Telegram HTML. Raw text is escaped first, so model output cannot inject tags.
func formatAIText(text string) string {
	escaped := html.EscapeString(truncateRunes(text, 6000))
	escaped = aiBoldPattern.ReplaceAllString(escaped, "<b>$1</b>")
	escaped = aiCodePattern.ReplaceAllString(escaped, "<code>$1</code>")
	return escaped
}

func truncateRunes(value string, limit int) string {
	value = strings.TrimSpace(value)
	if limit <= 0 {
		return value
	}
	runes := []rune(value)
	if len(runes) <= limit {
		return value
	}
	return string(runes[:limit]) + "…"
}

// compactLogLine turns common JSON log fields into a short readable line.
// Non-JSON lines are returned unchanged.
func compactLogLine(line string) string {
	var payload map[string]any
	if err := json.Unmarshal([]byte(line), &payload); err != nil {
		return line
	}
	keys := []string{"message", "msg", "error", "reason", "grpc.service", "grpc.method", "grpc.target", "http.method", "http.path", "http.status_code"}
	parts := make([]string, 0, len(keys))
	for _, key := range keys {
		value, ok := payload[key]
		if !ok {
			continue
		}
		text := strings.TrimSpace(fmt.Sprint(value))
		if text != "" {
			parts = append(parts, text)
		}
	}
	if len(parts) == 0 {
		return strings.Join(strings.Fields(strings.TrimSpace(line)), " ")
	}
	return strings.Join(strings.Fields(strings.TrimSpace(strings.Join(parts, " | "))), " ")
}

func formatCount(value float64) string {
	if value < 0 {
		return "0"
	}
	return fmt.Sprintf("%d", int64(math.Round(value)))
}

func truncate(value string, limit int) string {
	value = strings.TrimSpace(value)
	if limit <= 0 || len(value) <= limit {
		return value
	}
	cut := limit
	for cut > 0 && cut < len(value) && value[cut]&0xC0 == 0x80 {
		cut--
	}
	return value[:cut] + "…"
}

func humanizeDuration(d time.Duration) string {
	if d <= 0 {
		return "0s"
	}
	if d%time.Hour == 0 {
		return fmt.Sprintf("%dh", int(d.Hours()))
	}
	if d%time.Minute == 0 {
		return fmt.Sprintf("%dm", int(d.Minutes()))
	}
	return d.String()
}

// lokiRange formats a Prometheus/Loki range duration without zero components.
func lokiRange(d time.Duration) string {
	if d <= 0 {
		d = time.Hour
	}
	if d%time.Hour == 0 {
		return fmt.Sprintf("%dh", int(d.Hours()))
	}
	if d%time.Minute == 0 {
		return fmt.Sprintf("%dm", int(d.Minutes()))
	}
	return fmt.Sprintf("%ds", int(d.Seconds()))
}
