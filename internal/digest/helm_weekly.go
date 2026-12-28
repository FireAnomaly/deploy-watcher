package digest

import (
	"context"
	"encoding/json"
	"fmt"
	"html"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/FireAnomaly/deploy-watcher/internal/clients"
	"github.com/FireAnomaly/deploy-watcher/internal/config"
	"github.com/FireAnomaly/deploy-watcher/internal/detect/infra"
	"github.com/FireAnomaly/deploy-watcher/internal/model"
)

type helmWeeklyState struct {
	LastSentAt time.Time `json:"last_sent_at"`
}

func HelmWeeklyStatePath(cfg config.Config) string {
	base := strings.TrimSpace(cfg.Agent.StateFile)
	if base == "" {
		base = ".endministator-state.json"
	}
	return base + ".helm-weekly.json"
}

func ShouldSendWeeklyHelm(cfg config.Config, now time.Time) bool {
	if cfg.Helm.EffectiveUpstreamMode() != config.ModeWeekly {
		return false
	}
	interval := cfg.Helm.UpstreamDigestInterval.Duration
	if interval <= 0 {
		interval = 168 * time.Hour
	}
	raw, err := os.ReadFile(HelmWeeklyStatePath(cfg))
	if os.IsNotExist(err) {
		// Seed on first run so restarts never spam immediately.
		_ = saveHelmWeeklyState(HelmWeeklyStatePath(cfg), helmWeeklyState{LastSentAt: now})
		return false
	}
	if err != nil {
		return false
	}
	var st helmWeeklyState
	if err := json.Unmarshal(raw, &st); err != nil || st.LastSentAt.IsZero() {
		return false
	}
	return now.Sub(st.LastSentAt) >= interval
}

func SendWeeklyHelm(ctx context.Context, cfg config.Config, watcher *infra.HelmWatcher, tg *clients.TelegramClient, now time.Time) error {
	if tg == nil || !tg.ConfiguredForPush(cfg.Telegram.ChatID) || watcher == nil {
		return nil
	}
	findings, errs := watcher.RunUpstreamDigest(ctx, now)
	classic := RenderWeeklyHelmTelegram(findings, errs, now)
	rich := strings.ReplaceAll(classic, "\n", "<br>")
	threadID := strings.TrimSpace(cfg.Helm.UpstreamDigestThreadID)
	if threadID == "" {
		threadID = cfg.Telegram.ThreadID
	}
	if err := tg.SendAlert(ctx, cfg.Telegram.ChatID, threadID, rich, classic, nil); err != nil {
		return err
	}
	return saveHelmWeeklyState(HelmWeeklyStatePath(cfg), helmWeeklyState{LastSentAt: now})
}

func RenderWeeklyHelmTelegram(findings []model.Finding, errs []model.WatcherError, now time.Time) string {
	var b strings.Builder
	fmt.Fprintf(&b, "📦 <b>Еженедельный дайджест Helm/OCI</b> · %s UTC\n", now.UTC().Format("2006-01-02"))
	if len(findings) == 0 && len(errs) == 0 {
		b.WriteString("\n✅ Все чарты актуальны.")
		return b.String()
	}
	if len(findings) > 0 {
		fmt.Fprintf(&b, "\nНайдено обновлений/предупреждений: <b>%d</b>\n", len(findings))
		limit := min(len(findings), 25)
		for _, f := range findings[:limit] {
			fmt.Fprintf(&b, "• <b>%s</b>: %s\n", html.EscapeString(f.Title), html.EscapeString(f.Summary))
		}
		if len(findings) > limit {
			fmt.Fprintf(&b, "… ещё %d\n", len(findings)-limit)
		}
	}
	if len(errs) > 0 {
		fmt.Fprintf(&b, "\n⚠️ Ошибок проверки: %d\n", len(errs))
	}
	return strings.TrimRight(b.String(), "\n")
}

func saveHelmWeeklyState(path string, st helmWeeklyState) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	raw, err := json.MarshalIndent(st, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, raw, 0o600)
}
