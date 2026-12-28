package notify

import (
	"fmt"
	"html"
	"strings"
	"time"

	"github.com/FireAnomaly/deploy-watcher/internal/model"
)

// notificationGroup is presentation-only: every incident keeps its own identity,
// acknowledgement and retry state. Grouping a burst of Flux objects never claims
// that a shared revision, commit or root cause was established.
type notificationGroup struct {
	scope     string
	incidents []model.Incident
}

func notificationGroups(incidents []model.Incident) []notificationGroup {
	var groups []notificationGroup
	index := make(map[string]int, len(incidents))
	for _, inc := range incidents {
		scope := fluxGroupScope(inc)
		if scope == "" {
			groups = append(groups, notificationGroup{incidents: []model.Incident{inc}})
			continue
		}
		if i, ok := index[scope]; ok {
			groups[i].incidents = append(groups[i].incidents, inc)
			continue
		}
		index[scope] = len(groups)
		groups = append(groups, notificationGroup{scope: scope, incidents: []model.Incident{inc}})
	}
	for i := range groups {
		if len(groups[i].incidents) < 2 {
			groups[i].scope = ""
		}
	}
	return groups
}

// fluxGroupScope bundles unready objects of the same Flux kind in one cluster.
// Sources are excluded: a failing source is a distinct dependency, not a burst
// symptom of the resources that reference it.
func fluxGroupScope(inc model.Incident) string {
	root := inc.RootCause
	if root.Watcher != "helm" || root.Maintenance {
		return ""
	}
	kind := root.Labels["flux_kind"]
	switch kind {
	case "Kustomization", "HelmRelease":
		return inc.Cluster + "|" + kind
	default:
		return ""
	}
}

func fluxGroupKind(incidents []model.Incident) string {
	return incidents[0].RootCause.Labels["flux_kind"]
}

func fluxGroupEarliest(incidents []model.Incident) time.Time {
	var earliest time.Time
	for _, inc := range incidents {
		if inc.FirstSeen.IsZero() {
			continue
		}
		if earliest.IsZero() || inc.FirstSeen.Before(earliest) {
			earliest = inc.FirstSeen
		}
	}
	return earliest
}

func fluxObjectLabel(inc model.Incident) string {
	root := inc.RootCause
	if root.Namespace != "" && root.Service != "" {
		return root.Namespace + "/" + root.Service
	}
	if root.Service != "" {
		return root.Service
	}
	return strings.TrimPrefix(root.Resource, root.Labels["flux_kind"]+" ")
}

func writeFluxGroupHTML(b *strings.Builder, group notificationGroup, now time.Time) {
	kind := fluxGroupKind(group.incidents)
	worst := group.incidents[0].Severity
	for _, inc := range group.incidents {
		worst = model.MaxSeverity(worst, inc.Severity)
	}
	fmt.Fprintf(b, "%s <b>Flux %s: %d объектов не Ready</b>", severityBadge(worst), html.EscapeString(kind), len(group.incidents))
	if cluster := group.incidents[0].Cluster; cluster != "" {
		fmt.Fprintf(b, " · <code>%s</code>", html.EscapeString(cluster))
	}
	b.WriteByte('\n')
	if earliest := fluxGroupEarliest(group.incidents); !earliest.IsZero() {
		fmt.Fprintf(b, "⏱ %s\n", html.EscapeString(formatIncidentTime(model.Incident{FirstSeen: earliest}, now)))
	}
	for _, inc := range group.incidents {
		ready := inc.RootCause.Labels["flux_ready"]
		if ready == "" {
			ready = "not ready"
		}
		fmt.Fprintf(b, "• %s <code>%s</code> — ready=%q\n",
			severityBadge(inc.Severity), html.EscapeString(fluxObjectLabel(inc)), ready)
	}
	b.WriteString("<i>Сгруппировано для отображения. Общая причина или общий коммит не установлены; проверяйте объекты по отдельности.</i>\n")
	if len(group.incidents[0].ExploreLinks) > 0 {
		fmt.Fprintf(b, "📊 <a href=\"%s\">Grafana Explore</a>", html.EscapeString(group.incidents[0].ExploreLinks[0]))
	}
}

func writeFluxGroupMarkdown(b *strings.Builder, group notificationGroup, now time.Time) {
	kind := fluxGroupKind(group.incidents)
	worst := group.incidents[0].Severity
	for _, inc := range group.incidents {
		worst = model.MaxSeverity(worst, inc.Severity)
	}
	fmt.Fprintf(b, "### [%s] Flux %s: %d objects not Ready", strings.ToUpper(string(worst)), kind, len(group.incidents))
	if cluster := group.incidents[0].Cluster; cluster != "" {
		fmt.Fprintf(b, " (`%s`)", cluster)
	}
	b.WriteString("\n\n")
	if earliest := fluxGroupEarliest(group.incidents); !earliest.IsZero() {
		fmt.Fprintf(b, "- **Time:** %s\n", formatIncidentTime(model.Incident{FirstSeen: earliest}, now))
	}
	for _, inc := range group.incidents {
		ready := inc.RootCause.Labels["flux_ready"]
		if ready == "" {
			ready = "not ready"
		}
		fmt.Fprintf(b, "- `%s` — **%s** (ready=%q)\n", fluxObjectLabel(inc), inc.Severity, ready)
	}
	b.WriteString("- **Note:** grouped for presentation only; a shared cause or commit is not established.\n\n")
}
