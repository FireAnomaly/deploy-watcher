package clients

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/OpenRouterTeam/go-sdk/models/components"
	"github.com/FireAnomaly/deploy-watcher/internal/model"
)

// DigestLogGroup is one aggregated Loki level=error group in a digest prompt.
type DigestLogGroup struct {
	Namespace string
	Service   string
	Count     float64
}

// DigestLogSample is one redacted-before-export error line from Loki.
type DigestLogSample struct {
	Timestamp time.Time
	Namespace string
	Service   string
	Line      string
}

// AnalyzeDigest asks for an hourly digest narrative grounded in the latest
// infrastructure scan plus the Loki error aggregate and optional raw error
// texts. Samples are redacted best effort; callers must still opt in.
func (c *OpenRouterClient) AnalyzeDigest(ctx context.Context, report model.Report, cluster string, window time.Duration, logTotal float64, groups []DigestLogGroup, samples []DigestLogSample, sampleError string) (string, error) {
	systemPrompt := "Ты — русскоязычный SRE-ассистент периодической сводки мониторинга инфраструктуры (Grafana, VictoriaMetrics, Loki, Tempo, Pyroscope, Flux). " +
		"Отвечай ИСКЛЮЧИТЕЛЬНО НА РУССКОМ ЯЗЫКЕ. Это плановая сводка, а не подтверждённый инцидент. " +
		llmEvidencePolicy +
		"Сопоставь инфраструктурные находки с агрегатом и текстами ошибок Loki; прямо разделяй наблюдаемые факты, подтверждённые связи и гипотезы. " +
		"Не утверждай, что сбой произошёл, только по названию сервиса или совпадению времени. " +
		"Ответь 3-6 короткими пунктами: что происходит, какие сервисы/кластеры затронуты, что проверить дальше. Без Markdown-таблиц."
	return c.sendChatWithRetry(ctx, c.model, systemPrompt, buildDigestPrompt(report, cluster, window, logTotal, groups, samples, sampleError), components.ChatRequestEffortLow, false)
}

func buildDigestPrompt(report model.Report, cluster string, window time.Duration, logTotal float64, groups []DigestLogGroup, samples []DigestLogSample, sampleError string) string {
	exportText := RedactTelemetry
	var b strings.Builder
	fmt.Fprintf(&b, "Периодическая сводка endministator (скан %s).\n", report.GeneratedAt.UTC().Format(time.RFC3339))
	fmt.Fprintf(&b, "Кластеры скана: %s\n", exportText(strings.Join(report.Clusters, ", ")))
	fmt.Fprintf(&b, "Кластер логов: %s | окно: %s (%s – %s UTC)\n",
		exportText(cluster), humanizePromptDuration(window),
		report.GeneratedAt.Add(-window).UTC().Format("15:04"), report.GeneratedAt.UTC().Format("15:04"))
	fmt.Fprintf(&b, "Инциденты: %d (critical=%d, warning=%d, info=%d) | findings: %d | ошибки сбора: %d\n\n",
		report.Stats.TotalIncidents, report.Stats.CriticalCount, report.Stats.WarningCount, report.Stats.InfoCount,
		report.Stats.TotalFindings, report.Stats.WatcherErrors)

	b.WriteString("Инфраструктура и активные инциденты:\n")
	if len(report.Incidents) == 0 {
		b.WriteString("- активных инцидентов нет\n")
	}
	for i, inc := range report.Incidents {
		if i >= 15 {
			fmt.Fprintf(&b, "- ... и ещё %d инцидентов\n", len(report.Incidents)-15)
			break
		}
		maintenance := ""
		if inc.RootCause.Maintenance {
			maintenance = " maintenance=true"
		}
		fmt.Fprintf(&b, "- [%s] [%s] cluster=%s%s | %s\n",
			exportText(string(inc.Severity)), exportText(string(inc.Category)), exportText(inc.Cluster), maintenance,
			truncateRunes(exportText(inc.Title), 180))
		if inc.Summary != "" {
			fmt.Fprintf(&b, "  Summary: %s\n", truncateRunes(exportText(inc.Summary), 300))
		}
	}
	if len(report.Checks) > 0 {
		var healthy, firing, unknown int
		for _, check := range report.Checks {
			switch check.State {
			case "healthy":
				healthy++
			case "firing":
				firing++
			case "unknown":
				unknown++
			}
		}
		fmt.Fprintf(&b, "Проверки: healthy=%d, firing=%d, unknown=%d\n", healthy, firing, unknown)
	}
	if len(report.Errors) > 0 {
		b.WriteString("Ошибки сбора:\n")
		for i, err := range report.Errors {
			if i >= 3 {
				break
			}
			fmt.Fprintf(&b, "- %s/%s: %s\n", exportText(err.Watcher), exportText(err.Stage), truncateRunes(exportText(err.Error), 200))
		}
	}

	fmt.Fprintf(&b, "\nАгрегат Loki level=error за окно: %s\n", formatPromptCountValue(logTotal))
	if len(groups) == 0 {
		b.WriteString("- групп с ошибками нет\n")
	}
	for _, group := range groups {
		fmt.Fprintf(&b, "- %s — %s\n", exportText(digestGroupLabel(group.Namespace, group.Service)), formatPromptCountValue(group.Count))
	}

	if sampleError != "" {
		fmt.Fprintf(&b, "\nНе удалось получить тексты ошибок Loki: %s\n", truncateRunes(exportText(sampleError), 300))
	} else if len(samples) > 0 {
		b.WriteString("\nТексты ошибок Loki (выборка, чувствительные значения отредактированы best effort):\n")
		for _, sample := range samples {
			line := strings.ReplaceAll(sample.Line, "\r", "")
			line = strings.ReplaceAll(line, "\n", "\\n")
			fmt.Fprintf(&b, "[%s] %s: %s\n",
				sample.Timestamp.UTC().Format("15:04:05"),
				exportText(digestGroupLabel(sample.Namespace, sample.Service)),
				truncateRunes(exportText(line), 600))
		}
	} else {
		b.WriteString("\nТексты ошибок Loki не переданы.\n")
	}
	return b.String()
}

func digestGroupLabel(namespace, service string) string {
	switch {
	case namespace != "" && service != "":
		return namespace + "/" + service
	case namespace != "":
		return namespace
	case service != "":
		return service
	default:
		return "(без namespace/service)"
	}
}

func formatPromptCountValue(value float64) string {
	if value <= 0 {
		return "0"
	}
	return fmt.Sprintf("%.0f", value)
}

func humanizePromptDuration(d time.Duration) string {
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
