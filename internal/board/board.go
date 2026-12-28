// Package board maintains one pinned Telegram message with the current
// deployment situation. The message is edited in place; MessageID persists in
// a small state file so restarts keep the same pin.
package board

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"html"
	"log"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/FireAnomaly/deploy-watcher/internal/clients"
	"github.com/FireAnomaly/deploy-watcher/internal/config"
	"github.com/FireAnomaly/deploy-watcher/internal/model"
)

type state struct {
	ChatID    string    `json:"chat_id"`
	ThreadID  string    `json:"thread_id"`
	MessageID int64     `json:"message_id"`
	TextHash  string    `json:"text_hash"`
	Pinned    bool      `json:"pinned"`
	UpdatedAt time.Time `json:"updated_at"`
}

type Board struct {
	cfg       config.Config
	tg        *clients.TelegramClient
	statePath string

	mu sync.Mutex
}

func New(cfg config.Config, tg *clients.TelegramClient) *Board {
	statePath := strings.TrimSpace(cfg.Deployments.StateFile)
	if statePath == "" {
		base := strings.TrimSpace(cfg.Agent.StateFile)
		if base == "" {
			base = ".endministator-state.json"
		}
		statePath = base + ".deployments.json"
	}
	return &Board{cfg: cfg, tg: tg, statePath: statePath}
}

// Update verifies the current pinned message, re-pins the existing board if
// someone unpinned it, and recreates/pins a new message when the old one was
// deleted. It skips the text edit when the rendered text did not change.
func (b *Board) Update(ctx context.Context, report model.Report, now time.Time) error {
	if b.tg == nil || !b.tg.ConfiguredForPolling() {
		return fmt.Errorf("deploy board requires telegram.bot_token")
	}
	chatID := strings.TrimSpace(b.cfg.Telegram.ChatID)
	if chatID == "" {
		return fmt.Errorf("deploy board requires telegram.chat_id")
	}
	threadID := strings.TrimSpace(b.cfg.Deployments.ThreadID)
	if threadID == "" {
		threadID = b.cfg.Telegram.ThreadID
	}
	text := Render(b.cfg, report, now)
	hash := textHash(text)

	b.mu.Lock()
	defer b.mu.Unlock()

	st, err := b.load()
	if err != nil {
		return err
	}
	// Verify the pin instead of trusting state alone: a user can unpin the
	// board, and Telegram can drop the message. A getChat failure is logged but
	// does not prevent the normal text update; the next check can re-pin.
	pinnedID, pinCheckErr := b.tg.PinnedMessageID(ctx, chatID)
	if pinCheckErr != nil {
		log.Printf("deploy board: pinned-message check failed: %v", pinCheckErr)
	} else {
		st.Pinned = st.MessageID != 0 && pinnedID == st.MessageID
	}

	if st.MessageID != 0 && st.ChatID == chatID && st.ThreadID == threadID {
		if !st.Pinned {
			if pinErr := b.tg.PinChatMessage(ctx, chatID, st.MessageID); pinErr != nil {
				if !messageGone(pinErr) {
					return fmt.Errorf("pin deploy board: %w", pinErr)
				}
				st.MessageID = 0
			} else {
				st.Pinned = true
			}
		}
		if st.MessageID != 0 {
			if st.TextHash == hash {
				st.UpdatedAt = now
				return b.save(st)
			}
			if err := b.tg.EditMessageHTML(ctx, chatID, st.MessageID, text); err == nil {
				st.TextHash = hash
				st.UpdatedAt = now
				return b.save(st)
			} else if !messageGone(err) {
				return err
			}
		}
	}

	if st.MessageID != 0 && (st.ChatID != chatID || st.ThreadID != threadID) {
		_ = b.tg.UnpinChatMessage(ctx, st.ChatID, st.MessageID)
	}
	messageID, err := b.tg.SendMessageHTML(ctx, chatID, threadID, text)
	if err != nil {
		return err
	}
	next := state{
		ChatID:    chatID,
		ThreadID:  threadID,
		MessageID: messageID,
		TextHash:  hash,
		UpdatedAt: now,
	}
	if err := b.tg.PinChatMessage(ctx, chatID, messageID); err != nil {
		_ = b.save(next)
		return fmt.Errorf("pin deploy board: %w", err)
	}
	next.Pinned = true
	return b.save(next)
}

func (b *Board) load() (state, error) {
	var st state
	raw, err := os.ReadFile(b.statePath)
	if os.IsNotExist(err) {
		return st, nil
	}
	if err != nil {
		return st, fmt.Errorf("read deploy board state: %w", err)
	}
	if err := json.Unmarshal(raw, &st); err != nil {
		return st, fmt.Errorf("parse deploy board state %s: %w", b.statePath, err)
	}
	return st, nil
}

func (b *Board) save(st state) error {
	dir := filepath.Dir(b.statePath)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("create deploy board state dir: %w", err)
	}
	raw, err := json.MarshalIndent(st, "", "  ")
	if err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, "."+filepath.Base(b.statePath)+".tmp-*")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	if _, err := tmp.Write(raw); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmp.Name(), b.statePath)
}

func messageGone(err error) bool {
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "message to edit not found") ||
		strings.Contains(msg, "message can't be edited") ||
		strings.Contains(msg, "message to pin not found") ||
		strings.Contains(msg, "message_id_invalid")
}

func textHash(text string) string {
	sum := sha256.Sum256([]byte(text))
	return hex.EncodeToString(sum[:8])
}

// Render builds the HTML board. Only deployment/Flux/workload findings are
// included; PVC, node, Kafka, MySQL and application-error findings stay out.
func Render(cfg config.Config, report model.Report, now time.Time) string {
	incidents := deploymentIncidents(report)
	var b strings.Builder
	b.WriteString("📌 <b>Деплой-борд</b>\n")
	fmt.Fprintf(&b, "Скан: %s UTC · обновлено: %s UTC\n", report.GeneratedAt.UTC().Format("15:04"), now.UTC().Format("15:04"))
	critical, warning, info := 0, 0, 0
	for _, inc := range incidents {
		switch inc.Severity {
		case model.SeverityCritical:
			critical++
		case model.SeverityWarning:
			warning++
		case model.SeverityInfo:
			info++
		}
	}
	fmt.Fprintf(&b, "Итого: <b>%d</b> (🔴 %d · 🟠 %d · ℹ️ %d)\n", len(incidents), critical, warning, info)
	if len(report.Errors) > 0 {
		fmt.Fprintf(&b, "⚠️ Ошибки сбора: %d\n", len(report.Errors))
	}
	if len(incidents) == 0 {
		b.WriteString("\n✅ Проблем с деплоями нет.")
		return b.String()
	}

	clusters := orderedClusters(cfg, incidents)
	byCluster := make(map[string][]model.Incident, len(clusters))
	for _, inc := range incidents {
		cluster := inc.Cluster
		if cluster == "" {
			cluster = "unknown"
		}
		byCluster[cluster] = append(byCluster[cluster], inc)
	}
	maxItems := cfg.Deployments.MaxItems
	if maxItems <= 0 {
		maxItems = 20
	}
	shown := 0
	for _, cluster := range clusters {
		items := byCluster[cluster]
		if len(items) == 0 {
			fmt.Fprintf(&b, "\n<b>%s</b> — ✅ чисто", html.EscapeString(cluster))
			continue
		}
		fmt.Fprintf(&b, "\n<b>%s</b> — %d\n", html.EscapeString(cluster), len(items))
		for _, inc := range items {
			if shown >= maxItems {
				continue
			}
			fmt.Fprintf(&b, "%s <b>%s</b>", badge(inc.Severity), html.EscapeString(truncateRunes(inc.Title, 160)))
			if inc.RootCause.Maintenance {
				b.WriteString(" · <i>maintenance</i>")
			}
			b.WriteByte('\n')
			shown++
		}
	}
	if hidden := len(incidents) - shown; hidden > 0 {
		fmt.Fprintf(&b, "\n… ещё %d", hidden)
	}
	return strings.TrimRight(b.String(), "\n")
}

func deploymentIncidents(report model.Report) []model.Incident {
	out := make([]model.Incident, 0, len(report.Incidents))
	for _, inc := range report.Incidents {
		root := inc.RootCause
		if root.Watcher == "helm" {
			out = append(out, inc)
			continue
		}
		switch {
		case strings.HasPrefix(root.Resource, "deployment/"),
			strings.HasPrefix(root.Resource, "pod/"),
			strings.HasPrefix(root.Resource, "container/"):
			out = append(out, inc)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Severity.Rank() != out[j].Severity.Rank() {
			return out[i].Severity.Rank() > out[j].Severity.Rank()
		}
		if out[i].Cluster != out[j].Cluster {
			return out[i].Cluster < out[j].Cluster
		}
		return out[i].Title < out[j].Title
	})
	return out
}

func orderedClusters(cfg config.Config, incidents []model.Incident) []string {
	seen := map[string]bool{}
	var out []string
	for _, cluster := range cfg.Agent.Clusters {
		cluster = strings.TrimSpace(cluster)
		if cluster == "" || seen[cluster] {
			continue
		}
		seen[cluster] = true
		out = append(out, cluster)
	}
	var extras []string
	for _, inc := range incidents {
		cluster := inc.Cluster
		if cluster == "" {
			cluster = "unknown"
		}
		if !seen[cluster] {
			seen[cluster] = true
			extras = append(extras, cluster)
		}
	}
	sort.Strings(extras)
	return append(out, extras...)
}

func badge(sev model.Severity) string {
	switch sev {
	case model.SeverityCritical:
		return "🔴"
	case model.SeverityWarning:
		return "🟠"
	default:
		return "ℹ️"
	}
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
