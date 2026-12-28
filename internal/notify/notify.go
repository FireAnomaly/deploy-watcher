package notify

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/FireAnomaly/deploy-watcher/internal/config"
	"github.com/FireAnomaly/deploy-watcher/internal/model"
)

func RenderText(r model.Report) string {
	var b strings.Builder
	fmt.Fprintf(&b, "Endministator Report (%s | %dms)\n", r.GeneratedAt.UTC().Format(time.RFC3339), r.DurationMs)
	fmt.Fprintf(&b, "Clusters: %s | Watchers: %s\n", strings.Join(r.Clusters, ","), strings.Join(r.Watchers, ","))
	if r.AIStatus != "" {
		fmt.Fprintf(&b, "AI RCA: %s\n", r.AIStatus)
	}
	fmt.Fprintf(&b, "Incidents: %d (critical=%d, warning=%d, info=%d) | Raw findings: %d | Errors: %d\n",
		r.Stats.TotalIncidents, r.Stats.CriticalCount, r.Stats.WarningCount, r.Stats.InfoCount, r.Stats.TotalFindings, r.Stats.WatcherErrors)
	if r.AISummary != "" {
		fmt.Fprintf(&b, "\nAI Summary:\n%s\n", r.AISummary)
	}
	if len(r.Checks) > 0 {
		b.WriteString("\nChecks:\n")
		for _, check := range r.Checks {
			fmt.Fprintf(&b, "  - [%s] %s %s/%s/%s (shadow=%t): %s\n",
				check.State, check.Watcher, check.Cluster, check.Namespace, check.Service, check.Shadow, check.Reason)
		}
	}
	if len(r.Incidents) == 0 && len(r.Errors) == 0 && checksHealthy(r.Checks) {
		b.WriteString("\nOK: no incidents detected by the enabled watchers.\n")
		return b.String()
	}

	for i, inc := range r.Incidents {
		fmt.Fprintf(&b, "\n[%d] [%s] [%s] %s", i+1, strings.ToUpper(string(inc.Severity)), inc.Category, inc.Title)
		if inc.Cluster != "" {
			fmt.Fprintf(&b, " (cluster=%s)", inc.Cluster)
		}
		b.WriteByte('\n')
		timeInfo := formatIncidentTime(inc, r.GeneratedAt)
		fmt.Fprintf(&b, "    Time   : %s\n", timeInfo)
		if inc.RootCause.Maintenance {
			b.WriteString("    Class  : maintenance\n")
		}
		fmt.Fprintf(&b, "    Summary: %s\n", inc.Summary)
		if inc.RootCause.Remediation != "" {
			fmt.Fprintf(&b, "    Action : %s\n", inc.RootCause.Remediation)
		}
		if inc.LLMAnalysis != "" {
			fmt.Fprintf(&b, "    AI RCA : %s\n", strings.ReplaceAll(inc.LLMAnalysis, "\n", "\n           "))
		}
		for _, ev := range inc.RootCause.Evidence {
			if len(ev.Samples) > 0 {
				fmt.Fprintf(&b, "    Evidence (%s): %s\n", ev.Signal, strings.Join(ev.Samples, " | "))
			}
		}
		if len(inc.Impacted) > 0 {
			var names []string
			const maxShow = 8
			for i, imp := range inc.Impacted {
				if i >= maxShow {
					break
				}
				names = append(names, imp.Resource)
			}
			suffix := ""
			if len(inc.Impacted) > maxShow {
				suffix = fmt.Sprintf(" (+%d more)", len(inc.Impacted)-maxShow)
			}
			fmt.Fprintf(&b, "    Correlated symptoms (%d): %s%s\n", len(inc.Impacted), strings.Join(names, ", "), suffix)
		}
		if len(inc.ExploreLinks) > 0 {
			fmt.Fprintf(&b, "    Explore: %s\n", inc.ExploreLinks[0])
		}
	}

	if len(r.Errors) > 0 {
		b.WriteString("\nWatcher Errors:\n")
		for _, e := range r.Errors {
			fmt.Fprintf(&b, "  - [%s/%s] %s\n", e.Watcher, e.Stage, e.Error)
		}
	}
	return b.String()
}

func RenderMarkdown(r model.Report) string {
	var b strings.Builder
	fmt.Fprintf(&b, "## Endministator Report\n\n")
	fmt.Fprintf(&b, "- **Time:** `%s` (`%dms`)\n", r.GeneratedAt.UTC().Format(time.RFC3339), r.DurationMs)
	fmt.Fprintf(&b, "- **Clusters:** `%s`\n", strings.Join(r.Clusters, "`, `"))
	if r.AIStatus != "" {
		fmt.Fprintf(&b, "- **AI RCA:** %s\n", r.AIStatus)
	}
	fmt.Fprintf(&b, "- **Summary:** %d incidents (`critical`: %d, `warning`: %d, `info`: %d), %d watcher errors\n\n",
		r.Stats.TotalIncidents, r.Stats.CriticalCount, r.Stats.WarningCount, r.Stats.InfoCount, r.Stats.WatcherErrors)
	if r.AISummary != "" {
		fmt.Fprintf(&b, "### AI Summary\n\n%s\n\n", r.AISummary)
	}
	if len(r.Checks) > 0 {
		b.WriteString("### Checks\n\n")
		for _, check := range r.Checks {
			fmt.Fprintf(&b, "- **%s** | %s | %s/%s/%s | **shadow=%t**: %s\n",
				check.State, check.Watcher, check.Cluster, check.Namespace, check.Service, check.Shadow, check.Reason)
		}
		b.WriteByte('\n')
	}
	if len(r.Incidents) == 0 && len(r.Errors) == 0 && checksHealthy(r.Checks) {
		b.WriteString("All enabled checks completed without detected incidents.\n")
		return b.String()
	}

	for _, group := range notificationGroups(r.Incidents) {
		if group.scope != "" && len(group.incidents) > 1 {
			writeFluxGroupMarkdown(&b, group, r.GeneratedAt)
			continue
		}
		inc := group.incidents[0]
		badge := "INFO"
		switch inc.Severity {
		case model.SeverityCritical:
			badge = "CRITICAL"
		case model.SeverityWarning:
			badge = "WARNING"
		}
		fmt.Fprintf(&b, "### [%s] %s", badge, inc.Title)
		if inc.Cluster != "" {
			fmt.Fprintf(&b, " (`%s`)", inc.Cluster)
		}
		b.WriteString("\n\n")
		fmt.Fprintf(&b, "- **Time:** %s\n", formatIncidentTime(inc, r.GeneratedAt))
		fmt.Fprintf(&b, "- **Summary:** %s\n", inc.Summary)
		if inc.RootCause.Maintenance {
			b.WriteString("- **Class:** maintenance\n")
		}
		if inc.RootCause.Remediation != "" {
			fmt.Fprintf(&b, "- **Remediation:** %s\n", inc.RootCause.Remediation)
		}
		if inc.LLMAnalysis != "" {
			fmt.Fprintf(&b, "- **AI Root Cause Analysis:**\n%s\n", inc.LLMAnalysis)
		}
		for _, ev := range inc.RootCause.Evidence {
			if len(ev.Samples) > 0 {
				fmt.Fprintf(&b, "- **%s samples:** `%s`\n", ev.Signal, strings.Join(ev.Samples, "` | `"))
			}
		}
		if len(inc.Impacted) > 0 {
			b.WriteString("- **Correlated symptoms:**\n")
			const maxShow = 10
			for i, imp := range inc.Impacted {
				if i >= maxShow {
					fmt.Fprintf(&b, "  - ... and %d more symptom(s)\n", len(inc.Impacted)-maxShow)
					break
				}
				fmt.Fprintf(&b, "  - `%s`: %s\n", imp.Resource, imp.Summary)
			}
		}
		if len(inc.ExploreLinks) > 0 {
			fmt.Fprintf(&b, "- [Open in Grafana Explore](%s)\n", inc.ExploreLinks[0])
		}
		b.WriteByte('\n')
	}

	if len(r.Errors) > 0 {
		b.WriteString("### Watcher Errors\n\n")
		for _, e := range r.Errors {
			fmt.Fprintf(&b, "- `%s/%s`: %s\n", e.Watcher, e.Stage, e.Error)
		}
	}
	return b.String()
}

func checksHealthy(checks []model.CheckStatus) bool {
	for _, check := range checks {
		if check.State != "healthy" {
			return false
		}
	}
	return true
}

func RenderJSON(r model.Report) ([]byte, error) {
	return json.MarshalIndent(r, "", "  ")
}

func formatIncidentTime(inc model.Incident, now time.Time) string {
	if inc.FirstSeen.IsZero() {
		return now.Format("15:04:05 MST")
	}
	loc := time.Local
	first := inc.FirstSeen.In(loc).Format("15:04:05")
	if now.IsZero() {
		now = time.Now()
	}
	dur := now.Sub(inc.FirstSeen).Round(time.Second)
	if inc.Occurrences > 1 && dur > 5*time.Second {
		return fmt.Sprintf("%s (active for %s, %d checks)", first, humanizeDuration(dur), inc.Occurrences)
	}
	return fmt.Sprintf("%s (just detected)", first)
}

func humanizeDuration(d time.Duration) string {
	if d < time.Minute {
		return fmt.Sprintf("%ds", int(d.Seconds()))
	}
	if d < time.Hour {
		m := int(d.Minutes())
		s := int(d.Seconds()) % 60
		if s == 0 {
			return fmt.Sprintf("%dm", m)
		}
		return fmt.Sprintf("%dm %ds", m, s)
	}
	h := int(d.Hours())
	m := int(d.Minutes()) % 60
	if m == 0 {
		return fmt.Sprintf("%dh", h)
	}
	return fmt.Sprintf("%dh %dm", h, m)
}

// SendWebhook dispatches alertable incidents to a configured webhook or tgproxy endpoint.
func SendWebhook(ctx context.Context, cfg config.NotifyConfig, report model.Report, incidents []model.Incident) error {
	if strings.TrimSpace(cfg.WebhookURL) == "" || len(incidents) == 0 {
		return nil
	}
	filtered := make([]model.Incident, 0, len(incidents))
	for _, inc := range incidents {
		if inc.NotificationEligible(cfg.IncludeMaintenance) {
			filtered = append(filtered, inc)
		}
	}
	if len(filtered) == 0 {
		return nil
	}

	// Build Grafana/tgproxy compatible webhook payload alongside structured incidents.
	alerts := make([]map[string]any, 0, len(filtered))
	for _, inc := range filtered {
		anns := map[string]string{
			"summary":     inc.Title,
			"description": inc.Summary,
		}
		if len(inc.ExploreLinks) > 0 {
			anns["dashboard_url"] = inc.ExploreLinks[0]
		}
		alerts = append(alerts, map[string]any{
			"status": "firing",
			"labels": map[string]string{
				"alertname": inc.Title,
				"severity":  string(inc.Severity),
				"category":  string(inc.Category),
				"cluster":   inc.Cluster,
				"service":   inc.RootCause.Service,
			},
			"annotations": anns,
			"startsAt":    inc.FirstSeen.UTC().Format(time.RFC3339),
			"fingerprint": inc.Fingerprint,
		})
	}

	payload := map[string]any{
		"status":    "firing",
		"source":    "endministator",
		"title":     fmt.Sprintf("Endministator: %d infrastructure issue(s)", len(filtered)),
		"message":   RenderMarkdown(model.Report{GeneratedAt: report.GeneratedAt, DurationMs: report.DurationMs, Clusters: report.Clusters, Watchers: report.Watchers, Incidents: filtered, Stats: report.Stats}),
		"alerts":    alerts,
		"incidents": filtered,
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, cfg.WebhookURL, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if cfg.TelegramThreadID != "" {
		req.Header.Set("X-THREAD-ID", cfg.TelegramThreadID)
	}
	if cfg.TelegramChatID != "" {
		req.Header.Set("X-CHAT-ID", cfg.TelegramChatID)
	}
	if cfg.TelegramBotToken != "" {
		req.Header.Set("X-BOT-TOKEN", cfg.TelegramBotToken)
	}
	cli := &http.Client{Timeout: 10 * time.Second}
	resp, err := cli.Do(req)
	if err != nil {
		return fmt.Errorf("send webhook: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return fmt.Errorf("webhook HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	return nil
}
