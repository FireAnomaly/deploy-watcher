package notify

import (
	"fmt"
	"html"
	"strings"
	"time"

	"github.com/FireAnomaly/deploy-watcher/internal/clients"
	"github.com/FireAnomaly/deploy-watcher/internal/model"
)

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

// maxAlertKeyboardRows caps ack/silence rows so a large digest stays usable.
const maxAlertKeyboardRows = 10

// AlertKeyboard builds one ack/silence row per incident in batch order.
// Callback data: "ack:<fp16>", "s1:<fp16>", "s4:<fp16>", "s24:<fp16>".
func AlertKeyboard(incidents []model.Incident) *clients.TGInlineKeyboardMarkup {
	if len(incidents) == 0 {
		return nil
	}
	rows := make([][]clients.TGInlineKeyboardButton, 0, min(len(incidents), maxAlertKeyboardRows))
	for _, inc := range incidents {
		if len(rows) >= maxAlertKeyboardRows {
			break
		}
		fp := inc.Fingerprint
		label := incidentButtonLabel(inc)
		rows = append(rows, []clients.TGInlineKeyboardButton{
			{Text: "✅ " + label, CallbackData: "ack:" + fp},
			{Text: "🔕1ч", CallbackData: "s1:" + fp},
			{Text: "🔕4ч", CallbackData: "s4:" + fp},
			{Text: "🔕24ч", CallbackData: "s24:" + fp},
		})
	}
	return &clients.TGInlineKeyboardMarkup{InlineKeyboard: rows}
}

func incidentButtonLabel(inc model.Incident) string {
	name := inc.RootCause.Service
	if name == "" {
		name = inc.RootCause.Resource
	}
	if name == "" {
		name = inc.Title
	}
	return truncateStr(name, 20)
}

// RenderTelegramAlertsRich renders the digest for sendRichMessage: rich HTML
// collapses raw newlines, so line breaks become explicit <br> tags. Tag set
// (<b>, <i>, <code>, <a>, <br>) is valid in both rich and classic HTML.
func RenderTelegramAlertsRich(report model.Report, incidents []model.Incident) string {
	return strings.ReplaceAll(RenderTelegramAlerts(report, incidents), "\n", "<br>")
}

// RenderTelegramAlerts formats push alert notifications in Telegram HTML.
func RenderTelegramAlerts(report model.Report, incidents []model.Incident) string {
	var b strings.Builder
	fmt.Fprintf(&b, "<b>Endministator · Новые/активные алерты (%d)</b>\n", len(incidents))
	fmt.Fprintf(&b, "Кластеры: <code>%s</code>\n", html.EscapeString(strings.Join(report.Clusters, ", ")))
	if report.AISummary != "" {
		fmt.Fprintf(&b, "\n🤖 <b>AI Summary:</b>\n%s\n", html.EscapeString(report.AISummary))
	}

	for _, group := range notificationGroups(incidents) {
		b.WriteString("\n\n")
		if group.scope != "" && len(group.incidents) > 1 {
			writeFluxGroupHTML(&b, group, report.GeneratedAt)
		} else {
			writeIncidentHTML(&b, group.incidents[0], report.GeneratedAt)
		}
	}
	return b.String()
}

// RenderTelegramReport formats a complete command response (/check, /helm, /degradation, /connections, /applications) in Telegram HTML.
func RenderTelegramReport(report model.Report) string {
	var b strings.Builder
	fmt.Fprintf(&b, "<b>Endministator · Отчёт</b> (<code>%dms</code>)\n", report.DurationMs)
	fmt.Fprintf(&b, "Кластеры: <code>%s</code> | Ворчеры: <code>%s</code>\n",
		html.EscapeString(strings.Join(report.Clusters, ", ")),
		html.EscapeString(strings.Join(report.Watchers, ", ")))
	fmt.Fprintf(&b, "Инциденты: <b>%d</b> (🔴 %d · 🟠 %d · ℹ️ %d)",
		report.Stats.TotalIncidents, report.Stats.CriticalCount, report.Stats.WarningCount, report.Stats.InfoCount)
	if report.Stats.WatcherErrors > 0 {
		fmt.Fprintf(&b, " | ⚠️ Ошибок: %d", report.Stats.WatcherErrors)
	}
	b.WriteByte('\n')

	if report.AISummary != "" {
		fmt.Fprintf(&b, "\n🤖 <b>AI Summary:</b>\n%s\n", html.EscapeString(report.AISummary))
	}

	if len(report.Checks) > 0 {
		b.WriteString("\n<b>Проверки:</b>\n")
		for _, check := range report.Checks {
			fmt.Fprintf(&b, "• <b>%s</b> | <code>%s %s/%s/%s</code> | <b>shadow=%t</b>: %s\n",
				html.EscapeString(check.State), html.EscapeString(check.Watcher),
				html.EscapeString(check.Cluster), html.EscapeString(check.Namespace), html.EscapeString(check.Service),
				check.Shadow, html.EscapeString(check.Reason))
		}
	}
	if len(report.Incidents) == 0 && len(report.Errors) == 0 && checksHealthy(report.Checks) {
		b.WriteString("\n✅ Включённые проверки завершены: инциденты не выявлены.")
		return b.String()
	}

	for _, inc := range report.Incidents {
		b.WriteString("\n\n")
		writeIncidentHTML(&b, inc, report.GeneratedAt)
	}

	if len(report.Errors) > 0 {
		b.WriteString("\n\n⚠️ <b>Ошибки сбора:</b>\n")
		maxErr := min(len(report.Errors), 5)
		for i := range maxErr {
			e := report.Errors[i]
			fmt.Fprintf(&b, "• <code>%s/%s</code>: %s\n", html.EscapeString(e.Watcher), html.EscapeString(e.Stage), html.EscapeString(truncateStr(e.Error, 250)))
		}
		if len(report.Errors) > maxErr {
			fmt.Fprintf(&b, "… ещё %d ошибок", len(report.Errors)-maxErr)
		}
	}
	return b.String()
}

func writeIncidentHTML(b *strings.Builder, inc model.Incident, now time.Time) {
	fmt.Fprintf(b, "%s <b>%s</b>", severityBadge(inc.Severity), html.EscapeString(inc.Title))
	if inc.Cluster != "" {
		fmt.Fprintf(b, " · <code>%s</code>", html.EscapeString(inc.Cluster))
	}
	b.WriteByte('\n')
	if inc.RootCause.Maintenance {
		b.WriteString("<i>Maintenance</i>\n")
	}
	fmt.Fprintf(b, "⏱ %s\n", html.EscapeString(formatIncidentTime(inc, now)))
	fmt.Fprintf(b, "%s\n", html.EscapeString(truncateStr(inc.Summary, 600)))

	if inc.LLMAnalysis != "" {
		fmt.Fprintf(b, "🤖 <i>%s</i>\n", html.EscapeString(truncateStr(inc.LLMAnalysis, 600)))
	}
	if inc.RootCause.Remediation != "" {
		fmt.Fprintf(b, "🛠 <i>%s</i>\n", html.EscapeString(truncateStr(inc.RootCause.Remediation, 400)))
	}
	for _, ev := range inc.RootCause.Evidence {
		if len(ev.Samples) > 0 {
			fmt.Fprintf(b, "📌 <b>%s:</b> <code>%s</code>\n", html.EscapeString(ev.Signal), html.EscapeString(truncateStr(ev.Samples[0], 350)))
			break
		}
	}
	if len(inc.Impacted) > 0 {
		maxShow := min(len(inc.Impacted), 5)
		names := make([]string, 0, maxShow)
		for i := range maxShow {
			names = append(names, inc.Impacted[i].Resource)
		}
		extra := ""
		if len(inc.Impacted) > maxShow {
			extra = fmt.Sprintf(" (+%d)", len(inc.Impacted)-maxShow)
		}
		fmt.Fprintf(b, "🔗 Задето (%d): <code>%s</code>%s\n", len(inc.Impacted), html.EscapeString(strings.Join(names, ", ")), extra)
	}
	if len(inc.ExploreLinks) > 0 {
		fmt.Fprintf(b, "📊 <a href=\"%s\">Grafana Explore</a>", html.EscapeString(inc.ExploreLinks[0]))
	}
}

func truncateStr(s string, maxRunes int) string {
	cleaned := strings.Join(strings.Fields(strings.TrimSpace(s)), " ")
	r := []rune(cleaned)
	if len(r) <= maxRunes {
		return string(r)
	}
	return string(r[:maxRunes-1]) + "…"
}
