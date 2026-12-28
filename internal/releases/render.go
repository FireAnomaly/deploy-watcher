package releases

import (
	"fmt"
	"html"
	"strings"
	"time"
)

func RenderApplyFailureCard(rel *TrackedRelease, statusSummary string, lokiSamples []string, isTimeout bool) string {
	var b strings.Builder
	reason := "Flux Ready=False"
	if isTimeout {
		reason = "Таймаут раскатки"
	}
	fmt.Fprintf(&b, "🔴 <b>%s</b> · <code>%s</code> [%s]\n", html.EscapeString(reason), html.EscapeString(rel.ShortSHA), html.EscapeString(rel.Cluster))
	fmt.Fprintf(&b, "Коммит: %s\n", html.EscapeString(rel.Subject))
	fmt.Fprintf(&b, "Сервисы: %s\n", html.EscapeString(formatServicesLine(rel.Services)))
	if statusSummary != "" {
		fmt.Fprintf(&b, "Статус: <code>%s</code>\n", html.EscapeString(statusSummary))
	}
	if len(lokiSamples) > 0 {
		b.WriteString("\n<b>Ошибки flux-system:</b>\n")
		for _, s := range lokiSamples {
			fmt.Fprintf(&b, "• <code>%s</code>\n", html.EscapeString(truncate(s, 220)))
		}
	}
	return strings.TrimRight(b.String(), "\n")
}

func RenderFastCheckCard(rel *TrackedRelease, rep ReleaseDiffReport) string {
	var b strings.Builder
	fmt.Fprintf(&b, "🔴 <b>Быстрый чек после пуша</b> · <code>%s</code> [%s]\n", html.EscapeString(rel.ShortSHA), html.EscapeString(rel.Cluster))
	fmt.Fprintf(&b, "Коммит: %s\n", html.EscapeString(rel.Subject))
	for _, sd := range rep.Services {
		if !sd.HasProblems {
			continue
		}
		fmt.Fprintf(&b, "\n<b>%s</b> (%s)\n", html.EscapeString(sd.Service.Name), html.EscapeString(sd.Service.DiffSummary))
		writeServiceDiffBullets(&b, sd)
	}
	return strings.TrimRight(b.String(), "\n")
}

func RenderFinalCard(rel *TrackedRelease, rep ReleaseDiffReport) string {
	var b strings.Builder
	icon := "✅"
	if rep.Critical {
		icon = "🔴"
	} else if rep.HasProblems {
		icon = "⚠️"
	}
	fmt.Fprintf(&b, "%s <b>Push %s</b> [%s]: %s\n", icon, html.EscapeString(rel.ShortSHA), html.EscapeString(rel.Cluster), html.EscapeString(rel.Subject))
	fmt.Fprintf(&b, "Сервисы: %s\n", html.EscapeString(formatServicesLine(rel.Services)))
	if !rel.AppliedAt.IsZero() && !rel.DetectedAt.IsZero() {
		dur := rel.AppliedAt.Sub(rel.DetectedAt).Round(time.Second)
		if dur < 0 {
			dur = 0
		}
		fmt.Fprintf(&b, "Flux + Rollout: OK (%s)\n", dur)
	}

	b.WriteString("\n<b>Итоги за окно наблюдения:</b>\n")
	if !rep.HasProblems {
		b.WriteString("• Логи / gRPC / Рестарты / RAM: без регрессий\n")
		return strings.TrimRight(b.String(), "\n")
	}
	for _, sd := range rep.Services {
		if len(rep.Services) > 1 {
			fmt.Fprintf(&b, "<b>%s:</b>\n", html.EscapeString(sd.Service.Name))
		}
		if !sd.HasProblems {
			b.WriteString("• без изменений\n")
			continue
		}
		writeServiceDiffBullets(&b, sd)
	}
	return strings.TrimRight(b.String(), "\n")
}

func writeServiceDiffBullets(b *strings.Builder, sd ServiceDiff) {
	if sd.Restarts > 0 || sd.OOMKilled || len(sd.WaitingReasons) > 0 || sd.UnavailablePods > 0 {
		var parts []string
		if sd.Restarts > 0 {
			parts = append(parts, fmt.Sprintf("рестарты +%d", sd.Restarts))
		}
		if sd.OOMKilled {
			parts = append(parts, "OOMKilled")
		}
		if len(sd.WaitingReasons) > 0 {
			parts = append(parts, strings.Join(sd.WaitingReasons, ", "))
		}
		if sd.UnavailablePods > 0 {
			parts = append(parts, fmt.Sprintf("недоступно подов: %d", sd.UnavailablePods))
		}
		fmt.Fprintf(b, "• Поды: %s\n", html.EscapeString(strings.Join(parts, ", ")))
	}
	for _, ld := range sd.LogDiffs {
		if ld.Kind == "NEW" {
			fmt.Fprintf(b, "• Логи: <b>NEW</b> (%dx) — <code>%s</code>\n", ld.PostCount, html.EscapeString(truncate(ld.Diagnostic, 160)))
		} else {
			fmt.Fprintf(b, "• Логи: <b>SPIKE</b> (%d → %d, %.1fx) — <code>%s</code>\n", ld.BaselineCount, ld.PostCount, ld.Ratio, html.EscapeString(truncate(ld.Diagnostic, 160)))
		}
	}
	if sd.GRPCErrorSpiked {
		fmt.Fprintf(b, "• gRPC errors: %.2f%% → %.2f%%\n", sd.GRPCErrorBasePct, sd.GRPCErrorPostPct)
	}
	if sd.GRPCP95Degraded {
		pct := 0.0
		if sd.GRPCP95BaseMs > 0 {
			pct = 100 * (sd.GRPCP95PostMs - sd.GRPCP95BaseMs) / sd.GRPCP95BaseMs
		}
		fmt.Fprintf(b, "• gRPC p95: %.0fms → %.0fms (+%.0f%%)\n", sd.GRPCP95BaseMs, sd.GRPCP95PostMs, pct)
	}
	if sd.MemoryLeaking {
		fmt.Fprintf(b, "• RAM: рост +%.0f%% (+%.0f MiB)\n", sd.MemoryGrowthPct, sd.MemoryGrowthMB)
	}
	if sd.TraceSample != "" || sd.PyroscopeTopFunc != "" {
		var tp []string
		if sd.TraceSample != "" {
			if sd.TraceExploreURL != "" {
				tp = append(tp, fmt.Sprintf(`Trace: <a href="%s">%s</a>`, html.EscapeString(sd.TraceExploreURL), html.EscapeString(sd.TraceSample)))
			} else {
				tp = append(tp, "Trace: "+html.EscapeString(sd.TraceSample))
			}
		}
		if sd.PyroscopeTopFunc != "" {
			tp = append(tp, "Top func: <code>"+html.EscapeString(sd.PyroscopeTopFunc)+"</code>")
		}
		fmt.Fprintf(b, "• %s\n", strings.Join(tp, " | "))
	}
	if len(sd.ConnectionSamples) > 0 {
		fmt.Fprintf(b, "• Connections: %s\n", html.EscapeString(strings.Join(sd.ConnectionSamples, "; ")))
	}
}

func formatServicesLine(svcs []TrackedService) string {
	parts := make([]string, 0, len(svcs))
	for _, s := range svcs {
		parts = append(parts, fmt.Sprintf("%s (%s)", s.Name, s.DiffSummary))
	}
	return strings.Join(parts, ", ")
}

func truncate(s string, max int) string {
	s = strings.TrimSpace(s)
	if len(s) <= max {
		return s
	}
	return s[:max] + "…"
}
