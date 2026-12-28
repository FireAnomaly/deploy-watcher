package notify

import (
	"strings"
	"testing"
	"time"

	"github.com/FireAnomaly/deploy-watcher/internal/model"
)

func keyboardTestIncident(fp, service string) model.Incident {
	return model.Incident{
		Fingerprint: fp,
		Severity:    model.SeverityWarning,
		Title:       "title-" + fp,
		RootCause: model.Finding{
			Fingerprint: fp,
			Service:     service,
		},
	}
}

func TestAlertKeyboardRowsAndCallbackData(t *testing.T) {
	incidents := []model.Incident{
		keyboardTestIncident("0123456789abcdef", "mailing"),
		keyboardTestIncident("fedcba9876543210", ""),
	}
	markup := AlertKeyboard(incidents)
	if markup == nil || len(markup.InlineKeyboard) != 2 {
		t.Fatalf("want 2 rows: %+v", markup)
	}
	row := markup.InlineKeyboard[0]
	if len(row) != 4 {
		t.Fatalf("want ack + 3 silence buttons: %+v", row)
	}
	if row[0].CallbackData != "ack:0123456789abcdef" || !strings.Contains(row[0].Text, "mailing") {
		t.Fatalf("bad ack button: %+v", row[0])
	}
	for i, want := range []string{"s1:0123456789abcdef", "s4:0123456789abcdef", "s24:0123456789abcdef"} {
		if row[i+1].CallbackData != want {
			t.Fatalf("silence button %d = %q, want %q", i, row[i+1].CallbackData, want)
		}
		if len(row[i+1].CallbackData) > 64 {
			t.Fatalf("callback_data over telegram limit: %q", row[i+1].CallbackData)
		}
	}
	// Empty service falls back to a non-empty label.
	if markup.InlineKeyboard[1][0].Text == "✅ " || markup.InlineKeyboard[1][0].Text == "✅" {
		t.Fatalf("label must fall back to resource/title: %+v", markup.InlineKeyboard[1][0])
	}
}

func TestAlertKeyboardCapsRows(t *testing.T) {
	var incidents []model.Incident
	for i := range maxAlertKeyboardRows + 5 {
		incidents = append(incidents, keyboardTestIncident(strings.Repeat("a", 15)+string(rune('a'+i%26)), "svc"))
	}
	markup := AlertKeyboard(incidents)
	if len(markup.InlineKeyboard) != maxAlertKeyboardRows {
		t.Fatalf("rows = %d, want cap %d", len(markup.InlineKeyboard), maxAlertKeyboardRows)
	}
	if AlertKeyboard(nil) != nil {
		t.Fatal("empty incidents must produce nil markup")
	}
}

func TestRenderTelegramAlertsRichUsesBrInsteadOfNewlines(t *testing.T) {
	report := model.Report{GeneratedAt: time.Unix(1796014800, 0).UTC(), Clusters: []string{"dev"}}
	classic := RenderTelegramAlerts(report, []model.Incident{keyboardTestIncident("0123456789abcdef", "mailing")})
	rich := RenderTelegramAlertsRich(report, []model.Incident{keyboardTestIncident("0123456789abcdef", "mailing")})
	if !strings.Contains(classic, "\n") {
		t.Fatal("classic render must keep raw newlines")
	}
	if strings.Contains(rich, "\n") {
		t.Fatalf("rich render must not contain raw newlines: %q", rich)
	}
	if !strings.Contains(rich, "<br>") {
		t.Fatalf("rich render must use <br>: %q", rich)
	}
}
