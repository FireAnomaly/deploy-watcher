package bot

import (
	"context"
	"fmt"
	"html"
	"log"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/FireAnomaly/deploy-watcher/internal/clients"
	"github.com/FireAnomaly/deploy-watcher/internal/config"
	"github.com/FireAnomaly/deploy-watcher/internal/detect"
	"github.com/FireAnomaly/deploy-watcher/internal/engine"
	"github.com/FireAnomaly/deploy-watcher/internal/model"
	"github.com/FireAnomaly/deploy-watcher/internal/notify"
	"github.com/FireAnomaly/deploy-watcher/internal/releases"
)

type TelegramBot struct {
	cfg     config.Config
	arsenal detect.Arsenal
	tg      *clients.TelegramClient
	botUser clients.TGUser

	mu         sync.RWMutex
	lastReport *model.Report
	lastAt     time.Time
	// eng is the watch-loop engine; alert button callbacks mutate its state.
	eng *engine.Engine
}

func NewTelegramBot(cfg config.Config, arsenal detect.Arsenal, tg *clients.TelegramClient) *TelegramBot {
	return &TelegramBot{
		cfg:     cfg,
		arsenal: arsenal,
		tg:      tg,
	}
}

func (b *TelegramBot) Run(ctx context.Context, runWatchLoop bool) error {
	if !b.hasChatAccessPolicy() {
		return fmt.Errorf("telegram bot requires allowed_chat_ids, a numeric chat_id, or explicit allow_all_chats")
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	if b.tg == nil || !b.tg.ConfiguredForPolling() {
		return fmt.Errorf("telegram.bot_token is required to run telegram bot")
	}

	me, err := b.tg.GetMe(ctx)
	if err != nil {
		return fmt.Errorf("telegram getMe: %w", err)
	}
	b.botUser = me
	log.Printf("telegram bot connected as @%s (id=%d)", me.Username, me.ID)

	if err := b.tg.SetMyCommands(ctx, []clients.TGBotCommand{
		{Command: "check", Description: "Все включённые проверки инфраструктуры и приложений"},
		{Command: "helm", Description: "Актуальность Helm-чартов и статус Flux"},
		{Command: "degradation", Description: "Проверка деградации узлов, подов, Kafka, MySQL, gRPC"},
		{Command: "connections", Description: "Проверка всплесков ошибок соединений"},
		{Command: "applications", Description: "Ошибки приложений и телеметрия явных целей (opt-in)"},
		{Command: "status", Description: "Текущий статус Grafana и последнего скана"},
		{Command: "releases", Description: "Статус отслеживания GitOps-релизов"},
		{Command: "ask", Description: "Спросить ИИ о текущем состоянии инфраструктуры"},
		{Command: "help", Description: "Справка по командам"},
	}); err != nil {
		log.Printf("telegram setMyCommands error: %v", err)
	} else {
		log.Printf("telegram command menu registered")
	}

	var wg sync.WaitGroup
	if runWatchLoop {
		eng, err := engine.New(b.cfg, b.arsenal, nil)
		if err != nil {
			return err
		}
		b.eng = eng
		eng.SetVerbose(true)
		log.Printf("telegram watch loop enabled (interval=%s, notify_chat=%q)", b.cfg.Agent.Interval.Duration, b.cfg.Telegram.ChatID)
		wg.Add(1)
		go func() {
			defer wg.Done()
			eng.Watch(ctx, func(report model.Report, notified []model.Incident) {
				b.mu.Lock()
				r := report
				b.lastReport = &r
				b.lastAt = report.GeneratedAt
				b.mu.Unlock()
				log.Printf("watch tick: incidents=%d notified=%d errors=%d (%dms)",
					report.Stats.TotalIncidents, len(notified), len(report.Errors), report.DurationMs)
				for _, we := range report.Errors {
					log.Printf("watch error [%s/%s]: %s", we.Watcher, we.Stage, we.Error)
				}
			})
		}()
	}

	var offset int64
	pollSec := max(int(b.cfg.Telegram.PollTimeout.Duration.Seconds()), 5)
	commands, waitCommands := startCommandWorkers(ctx, b.HandleMessage)
	defer func() {
		cancel()
		waitCommands()
		wg.Wait()
	}()

	log.Printf("telegram polling started (timeout=%ds, allowed_chat=%q)", pollSec, b.cfg.Telegram.ChatID)

	for {
		if ctx.Err() != nil {
			return nil
		}
		updates, err := b.tg.GetUpdates(ctx, offset, pollSec)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			log.Printf("telegram getUpdates error: %v", err)
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(3 * time.Second):
			}
			continue
		}
		if len(updates) > 0 {
			log.Printf("telegram getUpdates received %d update(s)", len(updates))
		}
		for _, up := range updates {
			if up.UpdateID >= offset {
				offset = up.UpdateID + 1
			}
			if up.CallbackQuery != nil {
				b.handleCallback(ctx, up.CallbackQuery)
				continue
			}
			if up.Message == nil || strings.TrimSpace(up.Message.Text) == "" {
				continue
			}
			if !b.isChatAllowed(up.Message.Chat.ID) {
				log.Printf("ignoring message from unauthorized chat_id=%d (@%s)", up.Message.Chat.ID, up.Message.From.Username)
				continue
			}
			select {
			case <-ctx.Done():
				return nil
			case commands <- *up.Message:
			default:
				replyCtx, replyCancel := context.WithTimeout(ctx, 2*time.Second)
				threadID := ""
				if up.Message.MessageThreadID > 0 {
					threadID = strconv.FormatInt(up.Message.MessageThreadID, 10)
				}
				_ = b.tg.SendDirectHTML(replyCtx, strconv.FormatInt(up.Message.Chat.ID, 10), threadID,
					"Бот занят: очередь команд заполнена. Повторите запрос позже.")
				replyCancel()
			}
		}
	}
}

// handleCallback processes ack/silence button presses on alert messages.
func (b *TelegramBot) handleCallback(ctx context.Context, cq *clients.TGCallbackQuery) {
	var chatID int64
	if cq.Message != nil {
		chatID = cq.Message.Chat.ID
	}
	if chatID == 0 || !b.isChatAllowed(chatID) {
		log.Printf("ignoring callback from unauthorized chat_id=%d (@%s)", chatID, cq.From.Username)
		_ = b.tg.AnswerCallbackQuery(ctx, cq.ID, "Нет доступа")
		return
	}
	action, fp, ok := parseAlertCallback(cq.Data)
	if !ok {
		_ = b.tg.AnswerCallbackQuery(ctx, cq.ID, "Неизвестная кнопка")
		return
	}
	if b.eng == nil {
		_ = b.tg.AnswerCallbackQuery(ctx, cq.ID, "Watch-контур не запущен")
		return
	}

	note := "Инцидент уже неактивен"
	switch action {
	case "ack":
		done, err := b.eng.AckIncident(fp)
		if err != nil {
			note = "Ошибка сохранения: " + err.Error()
		} else if done {
			note = "✅ Принято: напоминания выключены до эскалации или повторения"
			log.Printf("alert acked fp=%s by @%s", fp, cq.From.Username)
		}
	case "s1", "s4", "s24":
		d := map[string]time.Duration{"s1": time.Hour, "s4": 4 * time.Hour, "s24": 24 * time.Hour}[action]
		until := time.Now().Add(d)
		done, err := b.eng.SilenceIncident(fp, until)
		if err != nil {
			note = "Ошибка сохранения: " + err.Error()
		} else if done {
			note = "🔕 Тихо до " + until.Format("15:04 02.01.2006")
			log.Printf("alert silenced fp=%s until=%s by @%s", fp, until.Format(time.RFC3339), cq.From.Username)
		}
	}
	if err := b.tg.AnswerCallbackQuery(ctx, cq.ID, note); err != nil {
		log.Printf("answerCallbackQuery error: %v", err)
	}

	// Remove the handled incident's row so the digest reflects what is muted.
	if cq.Message.ReplyMarkup != nil {
		var kept [][]clients.TGInlineKeyboardButton
		for _, row := range cq.Message.ReplyMarkup.InlineKeyboard {
			handled := false
			for _, btn := range row {
				if strings.HasSuffix(btn.CallbackData, ":"+fp) {
					handled = true
					break
				}
			}
			if !handled {
				kept = append(kept, row)
			}
		}
		if len(kept) != len(cq.Message.ReplyMarkup.InlineKeyboard) {
			markup := &clients.TGInlineKeyboardMarkup{InlineKeyboard: kept}
			if err := b.tg.EditMessageReplyMarkup(ctx, strconv.FormatInt(chatID, 10), cq.Message.MessageID, markup); err != nil {
				log.Printf("editMessageReplyMarkup error: %v", err)
			}
		}
	}
}

// parseAlertCallback decodes "ack:<fp16>", "s1:<fp16>", "s4:<fp16>", "s24:<fp16>".
func parseAlertCallback(data string) (action, fp string, ok bool) {
	action, fp, found := strings.Cut(data, ":")
	if !found || len(fp) != 16 {
		return "", "", false
	}
	switch action {
	case "ack", "s1", "s4", "s24":
		return action, fp, true
	}
	return "", "", false
}

func (b *TelegramBot) isChatAllowed(chatID int64) bool {
	if b.cfg.Telegram.AllowAllChats {
		return true
	}
	if len(b.cfg.Telegram.AllowedChatIDs) > 0 {
		for _, id := range b.cfg.Telegram.AllowedChatIDs {
			if id == chatID {
				return true
			}
		}
		return false
	}
	if b.cfg.Telegram.ChatID != "" {
		cfgID, err := strconv.ParseInt(strings.TrimSpace(b.cfg.Telegram.ChatID), 10, 64)
		if err == nil {
			return cfgID == chatID
		}
	}
	return false
}

func (b *TelegramBot) hasChatAccessPolicy() bool {
	if b.cfg.Telegram.AllowAllChats || len(b.cfg.Telegram.AllowedChatIDs) > 0 {
		return true
	}
	_, err := strconv.ParseInt(strings.TrimSpace(b.cfg.Telegram.ChatID), 10, 64)
	return err == nil
}

const (
	commandWorkerCount   = 4
	commandQueueCapacity = 16
)

// Workers discard queued commands on cancellation rather than draining a backlog.
func startCommandWorkers(ctx context.Context, handle func(context.Context, clients.TGMessage)) (chan<- clients.TGMessage, func()) {
	queue := make(chan clients.TGMessage, commandQueueCapacity)
	var wg sync.WaitGroup
	for range commandWorkerCount {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-ctx.Done():
					return
				case msg := <-queue:
					if ctx.Err() != nil {
						return
					}
					handle(ctx, msg)
				}
			}
		}()
	}
	return queue, wg.Wait
}

func (b *TelegramBot) HandleMessage(ctx context.Context, msg clients.TGMessage) {
	if ctx.Err() != nil || !b.isChatAllowed(msg.Chat.ID) {
		return
	}
	text := strings.TrimSpace(msg.Text)
	if text == "" {
		return
	}
	chatID := strconv.FormatInt(msg.Chat.ID, 10)
	threadID := ""
	if msg.MessageThreadID > 0 {
		threadID = strconv.FormatInt(msg.MessageThreadID, 10)
	}

	cmd, arg := parseCommand(text, b.botUser.Username)
	if cmd == "" {
		// In group chats ignore plain chatter unless the bot is explicitly mentioned.
		if msg.Chat.Type != "private" {
			if b.botUser.Username == "" || !strings.Contains(strings.ToLower(text), "@"+strings.ToLower(b.botUser.Username)) {
				return
			}
		}
		cmd = "ask"
		arg = strings.TrimSpace(strings.ReplaceAll(text, "@"+b.botUser.Username, ""))
	}

	log.Printf("telegram cmd=/%s chat=%s thread=%s from=@%s", cmd, chatID, threadID, msg.From.Username)
	_ = b.tg.SendChatAction(ctx, chatID, threadID, "typing")

	switch cmd {
	case "start", "help":
		if err := b.tg.SendDirectHTML(ctx, chatID, threadID, helpText()); err != nil {
			log.Printf("telegram send help failed: %v", err)
		}
	case "check":
		b.runAndReply(ctx, chatID, threadID, nil, arg)
	case "helm":
		b.runAndReply(ctx, chatID, threadID, []string{"helm"}, arg)
	case "degradation":
		b.runAndReply(ctx, chatID, threadID, []string{"degradation"}, arg)
	case "connections":
		b.runAndReply(ctx, chatID, threadID, []string{"connections"}, arg)
	case "applications":
		b.runAndReply(ctx, chatID, threadID, []string{"applications"}, arg)
	case "status":
		b.replyStatus(ctx, chatID, threadID)
	case "releases":
		b.replyReleases(ctx, chatID, threadID)
	case "ask":
		b.replyAsk(ctx, chatID, threadID, arg)
	default:
		_ = b.tg.SendDirectHTML(ctx, chatID, threadID, "Неизвестная команда. Нажми /help для списка команд.")
	}
}

func (b *TelegramBot) replyReleases(ctx context.Context, chatID, threadID string) {
	if !b.cfg.Releases.Enabled {
		_ = b.tg.SendDirectHTML(ctx, chatID, threadID, "Трекер релизов отключён (<code>releases.enabled: false</code>).")
		return
	}
	st, err := releases.NewTracker(b.cfg, b.arsenal).Status()
	if err != nil {
		_ = b.tg.SendDirectHTML(ctx, chatID, threadID, fmt.Sprintf("Ошибка чтения состояния релизов: <code>%s</code>", html.EscapeString(err.Error())))
		return
	}
	var msg strings.Builder
	msg.WriteString("🚀 <b>ReleaseTracker</b>\n")
	if st.LastSeenSHA != "" {
		short := st.LastSeenSHA
		if len(short) > 7 {
			short = short[:7]
		}
		fmt.Fprintf(&msg, "HEAD: <code>%s</code>\n", html.EscapeString(short))
	}
	if len(st.Releases) == 0 {
		msg.WriteString("\nАктивных и недавних релизов нет.")
	} else {
		start := 0
		if len(st.Releases) > 10 {
			start = len(st.Releases) - 10
		}
		for i := len(st.Releases) - 1; i >= start; i-- {
			r := st.Releases[i]
			fmt.Fprintf(&msg, "• <code>%s</code> [%s] <b>%s</b> — %s\n",
				html.EscapeString(r.ShortSHA), html.EscapeString(r.Cluster), html.EscapeString(string(r.State)), html.EscapeString(r.Subject))
		}
	}
	_ = b.tg.SendDirectHTML(ctx, chatID, threadID, strings.TrimRight(msg.String(), "\n"))
}

func (b *TelegramBot) runAndReply(ctx context.Context, chatID, threadID string, selected []string, clustersArg string) {
	runCfg := b.cfg
	if clusters := parseClustersArg(clustersArg); len(clusters) > 0 {
		runCfg.Agent.Clusters = clusters
	}
	label := "check (all enabled watchers: helm, degradation, connections, applications)"
	if len(selected) > 0 {
		label = strings.Join(selected, ", ")
	}
	if ackErr := b.tg.SendDirectHTML(ctx, chatID, threadID, fmt.Sprintf("⏳ Проверяю <code>%s</code> (%s)…", html.EscapeString(label), html.EscapeString(strings.Join(runCfg.Agent.Clusters, ", ")))); ackErr != nil {
		log.Printf("telegram send ack failed: %v", ackErr)
	}

	eng, err := engine.New(runCfg, b.arsenal, selected)
	if err != nil {
		_ = b.tg.SendDirectHTML(ctx, chatID, threadID, fmt.Sprintf("❌ Ошибка инициализации: <code>%s</code>", html.EscapeString(err.Error())))
		return
	}
	eng.SetVerbose(true)
	runCtx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()

	stopTyping := b.startTypingLoop(runCtx, chatID, threadID)
	report, _ := eng.RunOnce(runCtx, time.Now().UTC(), false)
	stopTyping()
	if len(selected) == 0 {
		b.mu.Lock()
		r := report
		b.lastReport = &r
		b.lastAt = report.GeneratedAt
		b.mu.Unlock()
	}
	log.Printf("telegram reply (%s): incidents=%d errors=%d (%dms)", label, report.Stats.TotalIncidents, report.Stats.WatcherErrors, report.DurationMs)

	replyHTML := notify.RenderTelegramReport(report)
	if sendErr := b.tg.SendDirectHTML(ctx, chatID, threadID, replyHTML); sendErr != nil {
		log.Printf("telegram send report failed: %v", sendErr)
	}
}

func (b *TelegramBot) replyStatus(ctx context.Context, chatID, threadID string) {
	var msg strings.Builder
	msg.WriteString("<b>Endministator · Статус</b>\n")
	if b.arsenal.Grafana != nil {
		h, err := b.arsenal.Grafana.Health(ctx)
		if err != nil {
			fmt.Fprintf(&msg, "Grafana: ❌ <code>%s</code>\n", html.EscapeString(err.Error()))
		} else {
			fmt.Fprintf(&msg, "Grafana: ✅ <code>v%s</code> (db=%s)\n", html.EscapeString(h.Version), html.EscapeString(h.Database))
		}
	}
	if b.arsenal.OpenRouter != nil {
		fmt.Fprintf(&msg, "AI: ✅ <code>%s</code>\n", html.EscapeString(b.arsenal.OpenRouter.Model()))
	} else {
		msg.WriteString("AI: выключен\n")
	}

	b.mu.RLock()
	last := b.lastReport
	lastAt := b.lastAt
	b.mu.RUnlock()

	if last == nil {
		msg.WriteString("\nПоследний скан ещё не выполнялся. Запусти /check.")
	} else {
		fmt.Fprintf(&msg, "\nПоследний скан (%s назад):\n", time.Since(lastAt).Round(time.Second))
		fmt.Fprintf(&msg, "Инциденты: <b>%d</b> (🔴 %d · 🟠 %d · ℹ️ %d)\n",
			last.Stats.TotalIncidents, last.Stats.CriticalCount, last.Stats.WarningCount, last.Stats.InfoCount)
		if last.AISummary != "" {
			fmt.Fprintf(&msg, "\n🤖 %s", html.EscapeString(last.AISummary))
		}
	}
	if err := b.tg.SendDirectHTML(ctx, chatID, threadID, msg.String()); err != nil {
		log.Printf("telegram send /status failed: %v", err)
	}
}

func (b *TelegramBot) replyAsk(ctx context.Context, chatID, threadID, question string) {
	if strings.TrimSpace(question) == "" {
		_ = b.tg.SendDirectHTML(ctx, chatID, threadID, "Укажи вопрос после команды, например: <code>/ask что сейчас сломано в production?</code>")
		return
	}

	b.mu.RLock()
	cached := b.lastReport
	fresh := cached != nil && time.Since(b.lastAt) < 60*time.Second
	b.mu.RUnlock()

	var report model.Report
	if fresh {
		log.Printf("telegram /ask using cached report (%d incidents)", cached.Stats.TotalIncidents)
		report = *cached
	} else {
		log.Printf("telegram /ask cache miss; running fresh scan")
		_ = b.tg.SendDirectHTML(ctx, chatID, threadID, "⏳ Собираю свежие данные для ответа…")
		eng, err := engine.New(b.cfg, b.arsenal, nil)
		if err != nil {
			_ = b.tg.SendDirectHTML(ctx, chatID, threadID, fmt.Sprintf("❌ Ошибка: <code>%s</code>", html.EscapeString(err.Error())))
			return
		}
		eng.SetVerbose(true)
		runCtx, cancel := context.WithTimeout(ctx, 2*time.Minute)
		defer cancel()
		stopTyping := b.startTypingLoop(runCtx, chatID, threadID)
		report, _ = eng.RunOnce(runCtx, time.Now().UTC(), false)
		stopTyping()
		b.mu.Lock()
		r := report
		b.lastReport = &r
		b.lastAt = report.GeneratedAt
		b.mu.Unlock()
	}

	if b.arsenal.OpenRouter == nil {
		log.Printf("telegram /ask fallback (OpenRouter disabled)")
		if err := b.tg.SendDirectHTML(ctx, chatID, threadID, "🤖 <i>OpenRouter не настроен — показываю актуальную сводку без ИИ:</i>\n\n"+notify.RenderTelegramReport(report)); err != nil {
			log.Printf("telegram /ask send fallback failed: %v", err)
		}
		return
	}

	log.Printf("telegram /ask querying OpenRouter (model=%s)...", b.arsenal.OpenRouter.Model())
	stopTyping := b.startTypingLoop(ctx, chatID, threadID)
	answer, err := b.arsenal.OpenRouter.AskQuestion(ctx, question, engine.ReportForExport(b.cfg, report))
	stopTyping()
	if err != nil {
		log.Printf("telegram /ask OpenRouter error: %v", err)
		_ = b.tg.SendDirectHTML(ctx, chatID, threadID, fmt.Sprintf("❌ Ошибка OpenRouter: <code>%s</code>", html.EscapeString(err.Error())))
		return
	}
	log.Printf("telegram /ask answered (%d chars)", len(answer))
	if sendErr := b.tg.SendDirectHTML(ctx, chatID, threadID, fmt.Sprintf("🤖 <b>Ответ по живому срезу (%d инц.):</b>\n\n%s", report.Stats.TotalIncidents, html.EscapeString(answer))); sendErr != nil {
		log.Printf("telegram /ask send failed: %v", sendErr)
	}
}

func (b *TelegramBot) startTypingLoop(ctx context.Context, chatID, threadID string) func() {
	tCtx, cancel := context.WithCancel(ctx)
	go func() {
		ticker := time.NewTicker(4 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-tCtx.Done():
				return
			case <-ticker.C:
				_ = b.tg.SendChatAction(tCtx, chatID, threadID, "typing")
			}
		}
	}()
	return cancel
}

func parseCommand(text, botUsername string) (cmd, arg string) {
	if !strings.HasPrefix(text, "/") {
		return "", ""
	}
	parts := strings.SplitN(text, " ", 2)
	rawCmd := strings.TrimPrefix(parts[0], "/")
	if len(parts) > 1 {
		arg = strings.TrimSpace(parts[1])
	}
	if atIdx := strings.IndexByte(rawCmd, '@'); atIdx >= 0 {
		target := rawCmd[atIdx+1:]
		rawCmd = rawCmd[:atIdx]
		if botUsername != "" && !strings.EqualFold(target, botUsername) {
			return "", ""
		}
	}
	return strings.ToLower(strings.TrimSpace(rawCmd)), arg
}

func parseClustersArg(arg string) []string {
	if strings.TrimSpace(arg) == "" {
		return nil
	}
	fields := strings.Fields(strings.ReplaceAll(arg, ",", " "))
	var out []string
	for _, f := range fields {
		if f != "" {
			out = append(out, f)
		}
	}
	return out
}

func helpText() string {
	return `<b>Endministator Bot</b> — мониторинг Grafana, VictoriaMetrics, Loki, Tempo, Pyroscope и Flux/Helm.

<b>Команды:</b>
• /check [cluster] — полная проверка включённых инфраструктурных и прикладных ворчеров
• /helm [cluster] — актуальность Helm-чартов и Flux GitOps
• /degradation [cluster] — деградация узлов, подов, Kafka, MySQL, gRPC
• /connections [cluster] — резкие всплески ошибок коннектов
• /applications [cluster] — ошибки приложений и телеметрия явных целей (opt-in, shadow виден в отчёте)
• /status — здоровье Grafana и сводка последнего скана
• /ask &lt;вопрос&gt; — спросить ИИ о текущих проблемах (или напиши вопрос напрямую в ЛС)`
}
