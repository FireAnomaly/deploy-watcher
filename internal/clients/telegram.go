package clients

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"html"
	"io"
	"log"
	"net/http"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
	"unicode/utf8"
)

const (
	telegramMaxRunes        = 3900
	telegramMaxVisibleUTF16 = 3800
	telegramMaxEntities     = 80
	telegramMaxRawBytes     = 24000
)

type TelegramClient struct {
	http       *http.Client
	botToken   string
	apiURL     string
	tgProxyURL string
	// richOff disables sendRichMessage: via config or after the API reports
	// the method as unknown.
	richOff atomic.Bool
}

type TGUser struct {
	ID        int64  `json:"id"`
	IsBot     bool   `json:"is_bot"`
	FirstName string `json:"first_name"`
	Username  string `json:"username"`
}

type TGChat struct {
	ID    int64  `json:"id"`
	Type  string `json:"type"`
	Title string `json:"title"`
}

type TGMessage struct {
	MessageID       int64                   `json:"message_id"`
	MessageThreadID int64                   `json:"message_thread_id,omitempty"`
	From            TGUser                  `json:"from"`
	Chat            TGChat                  `json:"chat"`
	Date            int64                   `json:"date"`
	Text            string                  `json:"text"`
	ReplyMarkup     *TGInlineKeyboardMarkup `json:"reply_markup,omitempty"`
}

type TGInlineKeyboardButton struct {
	Text         string `json:"text"`
	CallbackData string `json:"callback_data,omitempty"`
}

type TGInlineKeyboardMarkup struct {
	InlineKeyboard [][]TGInlineKeyboardButton `json:"inline_keyboard"`
}

type TGCallbackQuery struct {
	ID      string     `json:"id"`
	From    TGUser     `json:"from"`
	Message *TGMessage `json:"message,omitempty"`
	Data    string     `json:"data,omitempty"`
}

type TGUpdate struct {
	UpdateID      int64            `json:"update_id"`
	Message       *TGMessage       `json:"message,omitempty"`
	CallbackQuery *TGCallbackQuery `json:"callback_query,omitempty"`
}

type TGBotCommand struct {
	Command     string `json:"command"`
	Description string `json:"description"`
}

func NewTelegramClient(botToken, apiURL, tgProxyURL string, timeout time.Duration) *TelegramClient {
	if strings.TrimSpace(apiURL) == "" {
		apiURL = "https://api.telegram.org"
	}
	if timeout <= 0 {
		timeout = 35 * time.Second
	}
	return &TelegramClient{
		http:       &http.Client{Timeout: timeout},
		botToken:   strings.TrimSpace(botToken),
		apiURL:     strings.TrimRight(strings.TrimSpace(apiURL), "/"),
		tgProxyURL: strings.TrimRight(strings.TrimSpace(tgProxyURL), "/"),
	}
}

func (t *TelegramClient) ConfiguredForPolling() bool {
	return t.botToken != ""
}

func (t *TelegramClient) ConfiguredForPush(chatID string) bool {
	if t.botToken == "" || strings.TrimSpace(chatID) == "" {
		return false
	}
	return t.tgProxyURL != "" || t.apiURL != ""
}

func (t *TelegramClient) GetMe(ctx context.Context) (TGUser, error) {
	var res struct {
		OK          bool   `json:"ok"`
		Description string `json:"description"`
		Result      TGUser `json:"result"`
	}
	if err := t.callBotAPI(ctx, "getMe", nil, &res); err != nil {
		return TGUser{}, err
	}
	if !res.OK {
		return TGUser{}, fmt.Errorf("telegram getMe: %s", res.Description)
	}
	return res.Result, nil
}

func (t *TelegramClient) SetMyCommands(ctx context.Context, cmds []TGBotCommand) error {
	var res struct {
		OK          bool   `json:"ok"`
		Description string `json:"description"`
	}
	payload := map[string]any{"commands": cmds}
	if err := t.callBotAPI(ctx, "setMyCommands", payload, &res); err != nil {
		return err
	}
	if !res.OK {
		return fmt.Errorf("telegram setMyCommands: %s", res.Description)
	}
	return nil
}

func (t *TelegramClient) GetUpdates(ctx context.Context, offset int64, timeoutSec int) ([]TGUpdate, error) {
	if timeoutSec <= 0 {
		timeoutSec = 25
	}
	payload := map[string]any{
		"offset":          offset,
		"timeout":         timeoutSec,
		"allowed_updates": []string{"message", "callback_query"},
	}
	var res struct {
		OK          bool       `json:"ok"`
		Description string     `json:"description"`
		Result      []TGUpdate `json:"result"`
	}
	if err := t.callBotAPI(ctx, "getUpdates", payload, &res); err != nil {
		return nil, err
	}
	if !res.OK {
		return nil, fmt.Errorf("telegram getUpdates: %s", res.Description)
	}
	return res.Result, nil
}

func (t *TelegramClient) SendChatAction(ctx context.Context, chatID, threadID, action string) error {
	payload := map[string]any{
		"chat_id": chatID,
		"action":  action,
	}
	if tid, err := strconv.ParseInt(strings.TrimSpace(threadID), 10, 64); err == nil && tid > 0 {
		payload["message_thread_id"] = tid
	}
	var res struct {
		OK bool `json:"ok"`
	}
	return t.callBotAPI(ctx, "sendChatAction", payload, &res)
}

// SendHTML delivers an HTML message, automatically chunking at safe paragraph boundaries
// within Telegram's visible character and entity limits.
// Uses tgproxy_url if configured for push, otherwise calls Telegram Bot API directly.
func (t *TelegramClient) SendHTML(ctx context.Context, chatID, threadID, htmlText string) error {
	return t.deliverHTML(ctx, chatID, threadID, htmlText, t.tgProxyURL != "", nil)
}

// SendHTMLWithMarkup attaches an inline keyboard to the last chunk of the
// message. The tgproxy relay cannot carry keyboards; markup is dropped there.
func (t *TelegramClient) SendHTMLWithMarkup(ctx context.Context, chatID, threadID, htmlText string, markup *TGInlineKeyboardMarkup) error {
	return t.deliverHTML(ctx, chatID, threadID, htmlText, t.tgProxyURL != "", markup)
}

// SetRichMessagesEnabled toggles the sendRichMessage path (telegram.rich_messages).
func (t *TelegramClient) SetRichMessagesEnabled(enabled bool) {
	t.richOff.Store(!enabled)
}

// richMaxRunes stays under the documented 32768-char rich message limit.
const richMaxRunes = 32000

// SendAlert delivers an alert digest as one rich message when possible and
// falls back to the classic chunked sendMessage path otherwise. richHTML and
// classicHTML are the same digest in the two wire formats (rich collapses
// raw newlines, so it uses <br>).
func (t *TelegramClient) SendAlert(ctx context.Context, chatID, threadID, richHTML, classicHTML string, markup *TGInlineKeyboardMarkup) error {
	if !t.richOff.Load() && t.tgProxyURL == "" && utf8.RuneCountInString(richHTML) <= richMaxRunes {
		err := t.sendRichMessage(ctx, chatID, threadID, richHTML, markup)
		if err == nil {
			return nil
		}
		if strings.Contains(err.Error(), "HTTP 404") {
			t.richOff.Store(true)
			log.Printf("telegram sendRichMessage unknown to this Bot API, using chunked sendMessage from now on: %v", err)
		} else {
			log.Printf("telegram sendRichMessage failed, falling back to chunked sendMessage: %v", err)
		}
	}
	return t.deliverHTML(ctx, chatID, threadID, classicHTML, t.tgProxyURL != "", markup)
}

func (t *TelegramClient) sendRichMessage(ctx context.Context, chatID, threadID, htmlText string, markup *TGInlineKeyboardMarkup) error {
	payload := map[string]any{
		"chat_id": chatID,
		"rich_message": map[string]any{
			"html":                  htmlText,
			"skip_entity_detection": true,
		},
	}
	if tid, err := strconv.ParseInt(strings.TrimSpace(threadID), 10, 64); err == nil && tid > 0 {
		payload["message_thread_id"] = tid
	}
	if markup != nil && len(markup.InlineKeyboard) > 0 {
		payload["reply_markup"] = markup
	}
	var res struct {
		OK          bool   `json:"ok"`
		Description string `json:"description"`
	}
	if err := t.callBotAPI(ctx, "sendRichMessage", payload, &res); err != nil {
		return err
	}
	if !res.OK {
		return fmt.Errorf("telegram sendRichMessage: %s", res.Description)
	}
	log.Printf("telegram sendRichMessage ok chat=%s thread=%s (%d bytes)", chatID, threadID, len(htmlText))
	return nil
}

// SendDirectHTML always uses the Telegram Bot API directly (used for interactive bot replies).
func (t *TelegramClient) SendDirectHTML(ctx context.Context, chatID, threadID, htmlText string) error {
	return t.deliverHTML(ctx, chatID, threadID, htmlText, false, nil)
}

func (t *TelegramClient) deliverHTML(ctx context.Context, chatID, threadID, htmlText string, useProxy bool, markup *TGInlineKeyboardMarkup) error {
	chunks := ChunkTelegramHTML(htmlText, telegramMaxVisibleUTF16, telegramMaxEntities, telegramMaxRawBytes)
	if len(chunks) > 1 {
		chunks = ChunkTelegramHTML(htmlText, telegramMaxVisibleUTF16-48, telegramMaxEntities-2, telegramMaxRawBytes-128)
	}
	for idx, chunk := range chunks {
		if len(chunks) > 1 && idx > 0 {
			chunk = fmt.Sprintf("<i>(продолжение %d/%d)</i>\n\n%s", idx+1, len(chunks), chunk)
		}
		chunkMarkup := markup
		if idx < len(chunks)-1 {
			chunkMarkup = nil
		}
		if useProxy {
			if chunkMarkup != nil {
				log.Printf("telegram tgproxy cannot carry inline keyboards; dropping markup chat=%s", chatID)
			}
			if err := t.sendViaTGProxy(ctx, chatID, threadID, chunk); err != nil {
				return err
			}
			log.Printf("telegram tgproxy sent chat=%s thread=%s chunk=%d/%d (%d bytes)", chatID, threadID, idx+1, len(chunks), len(chunk))
			continue
		}
		if err := t.sendDirectHTML(ctx, chatID, threadID, chunk, chunkMarkup); err != nil {
			return err
		}
		log.Printf("telegram sendMessage ok chat=%s thread=%s chunk=%d/%d (%d bytes)", chatID, threadID, idx+1, len(chunks), len(chunk))
	}
	return nil
}

func (t *TelegramClient) AnswerCallbackQuery(ctx context.Context, id, text string) error {
	var res struct {
		OK bool `json:"ok"`
	}
	return t.callBotAPI(ctx, "answerCallbackQuery", map[string]any{
		"callback_query_id": id,
		"text":              text,
	}, &res)
}

// EditMessageReplyMarkup replaces the inline keyboard of an existing message;
// an empty keyboard removes the buttons entirely.
func (t *TelegramClient) EditMessageReplyMarkup(ctx context.Context, chatID string, messageID int64, markup *TGInlineKeyboardMarkup) error {
	if markup == nil {
		markup = &TGInlineKeyboardMarkup{InlineKeyboard: [][]TGInlineKeyboardButton{}}
	}
	var res struct {
		OK bool `json:"ok"`
	}
	return t.callBotAPI(ctx, "editMessageReplyMarkup", map[string]any{
		"chat_id":      chatID,
		"message_id":   messageID,
		"reply_markup": markup,
	}, &res)
}

// SendMessageHTML sends one classic HTML message and returns its message_id.
// It is used for the editable pinned deploy board, not for alerts/digests.
func (t *TelegramClient) SendMessageHTML(ctx context.Context, chatID, threadID, htmlText string) (int64, error) {
	payload := map[string]any{
		"chat_id":                  chatID,
		"text":                     htmlText,
		"parse_mode":               "HTML",
		"disable_web_page_preview": true,
	}
	if tid, err := strconv.ParseInt(strings.TrimSpace(threadID), 10, 64); err == nil && tid > 0 {
		payload["message_thread_id"] = tid
	}
	var res struct {
		OK     bool `json:"ok"`
		Result struct {
			MessageID int64 `json:"message_id"`
		} `json:"result"`
		Description string `json:"description"`
	}
	if err := t.callBotAPI(ctx, "sendMessage", payload, &res); err != nil {
		return 0, err
	}
	if !res.OK || res.Result.MessageID == 0 {
		return 0, fmt.Errorf("telegram sendMessage: %s", res.Description)
	}
	return res.Result.MessageID, nil
}

// EditMessageHTML edits an existing classic HTML message in place.
func (t *TelegramClient) EditMessageHTML(ctx context.Context, chatID string, messageID int64, htmlText string) error {
	var res struct {
		OK          bool   `json:"ok"`
		Description string `json:"description"`
	}
	err := t.callBotAPI(ctx, "editMessageText", map[string]any{
		"chat_id":                  chatID,
		"message_id":               messageID,
		"text":                     htmlText,
		"parse_mode":               "HTML",
		"disable_web_page_preview": true,
	}, &res)
	if err != nil && strings.Contains(strings.ToLower(err.Error()), "message is not modified") {
		return nil
	}
	return err
}

// PinnedMessageID returns the chat's current pinned message id, or 0 when
// nothing is pinned. It is used to verify that the deploy board is still the
// pinned message after manual unpin or message deletion.
func (t *TelegramClient) PinnedMessageID(ctx context.Context, chatID string) (int64, error) {
	var res struct {
		OK     bool `json:"ok"`
		Result struct {
			PinnedMessage *struct {
				MessageID int64 `json:"message_id"`
			} `json:"pinned_message"`
		} `json:"result"`
		Description string `json:"description"`
	}
	if err := t.callBotAPI(ctx, "getChat", map[string]any{"chat_id": chatID}, &res); err != nil {
		return 0, err
	}
	if !res.OK {
		return 0, fmt.Errorf("telegram getChat: %s", res.Description)
	}
	if res.Result.PinnedMessage == nil {
		return 0, nil
	}
	return res.Result.PinnedMessage.MessageID, nil
}

// PinChatMessage pins a board message without a notification sound.
func (t *TelegramClient) PinChatMessage(ctx context.Context, chatID string, messageID int64) error {
	var res struct {
		OK          bool   `json:"ok"`
		Description string `json:"description"`
	}
	return t.callBotAPI(ctx, "pinChatMessage", map[string]any{
		"chat_id":              chatID,
		"message_id":           messageID,
		"disable_notification": true,
	}, &res)
}

// UnpinChatMessage unpins a previous board message when its target chat changed.
func (t *TelegramClient) UnpinChatMessage(ctx context.Context, chatID string, messageID int64) error {
	var res struct {
		OK          bool   `json:"ok"`
		Description string `json:"description"`
	}
	return t.callBotAPI(ctx, "unpinChatMessage", map[string]any{
		"chat_id":    chatID,
		"message_id": messageID,
	}, &res)
}

func (t *TelegramClient) sendDirectHTML(ctx context.Context, chatID, threadID, htmlText string, markup *TGInlineKeyboardMarkup) error {
	payload := map[string]any{
		"chat_id":                  chatID,
		"text":                     htmlText,
		"parse_mode":               "HTML",
		"disable_web_page_preview": true,
	}
	if markup != nil && len(markup.InlineKeyboard) > 0 {
		payload["reply_markup"] = markup
	}
	if tid, err := strconv.ParseInt(strings.TrimSpace(threadID), 10, 64); err == nil && tid > 0 {
		payload["message_thread_id"] = tid
	}
	var res struct {
		OK          bool   `json:"ok"`
		Description string `json:"description"`
	}
	if err := t.callBotAPI(ctx, "sendMessage", payload, &res); err != nil {
		// If Telegram rejected HTML entities (HTTP 400), retry once as plain text so the alert isn't lost.
		if strings.Contains(err.Error(), "HTTP 400") {
			log.Printf("telegram sendMessage HTML rejected (%v); retrying plain text", err)
			plainChunks := ChunkTelegramMessage(stripTelegramHTML(htmlText), 4000)
			for _, pc := range plainChunks {
				plainPayload := map[string]any{
					"chat_id":                  chatID,
					"text":                     pc,
					"disable_web_page_preview": true,
				}
				if tid, tErr := strconv.ParseInt(strings.TrimSpace(threadID), 10, 64); tErr == nil && tid > 0 {
					plainPayload["message_thread_id"] = tid
				}
				var plainRes struct {
					OK          bool   `json:"ok"`
					Description string `json:"description"`
				}
				if pErr := t.callBotAPI(ctx, "sendMessage", plainPayload, &plainRes); pErr != nil || !plainRes.OK {
					if pErr != nil {
						return fmt.Errorf("%w (plain-text fallback: %v)", err, pErr)
					}
					return fmt.Errorf("%w (plain-text fallback: %s)", err, plainRes.Description)
				}
			}
			return nil
		}
		return err
	}
	if !res.OK {
		return fmt.Errorf("telegram sendMessage: %s", res.Description)
	}
	return nil
}

func (t *TelegramClient) sendViaTGProxy(ctx context.Context, chatID, threadID, htmlText string) error {
	body, err := json.Marshal(map[string]string{
		"message": htmlText,
	})
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, t.tgProxyURL, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-BOT-TOKEN", t.botToken)
	req.Header.Set("X-CHAT-ID", strings.TrimSpace(chatID))
	if tid := strings.TrimSpace(threadID); tid != "" {
		req.Header.Set("X-THREAD-ID", tid)
	}
	resp, err := t.http.Do(req)
	if err != nil {
		return fmt.Errorf("tgproxy send: %w", err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("tgproxy HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	return nil
}

func (t *TelegramClient) callBotAPI(ctx context.Context, method string, payload any, out any) error {
	if t.botToken == "" {
		return fmt.Errorf("telegram bot_token is empty")
	}
	endpoint := fmt.Sprintf("%s/bot%s/%s", t.apiURL, t.botToken, method)
	var rawPayload []byte
	httpMethod := http.MethodGet
	if payload != nil {
		httpMethod = http.MethodPost
		var err error
		rawPayload, err = json.Marshal(payload)
		if err != nil {
			return err
		}
	}

	const maxAttempts = 3
	for attempt := 0; attempt < maxAttempts; attempt++ {
		var bodyReader io.Reader
		if rawPayload != nil {
			bodyReader = bytes.NewReader(rawPayload)
		}
		req, err := http.NewRequestWithContext(ctx, httpMethod, endpoint, bodyReader)
		if err != nil {
			return err
		}
		if rawPayload != nil {
			req.Header.Set("Content-Type", "application/json")
		}
		resp, err := t.http.Do(req)
		if err != nil {
			return fmt.Errorf("telegram %s: %w", method, err)
		}
		raw, readErr := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
		resp.Body.Close()
		if readErr != nil {
			return fmt.Errorf("telegram %s read: %w", method, readErr)
		}

		if resp.StatusCode == http.StatusTooManyRequests && attempt+1 < maxAttempts {
			var rateResp struct {
				Parameters struct {
					RetryAfter int `json:"retry_after"`
				} `json:"parameters"`
			}
			_ = json.Unmarshal(raw, &rateResp)
			waitSec := rateResp.Parameters.RetryAfter
			if waitSec <= 0 {
				waitSec = 2
			}
			if waitSec > 15 {
				waitSec = 15
			}
			timer := time.NewTimer(time.Duration(waitSec) * time.Second)
			select {
			case <-ctx.Done():
				timer.Stop()
				return fmt.Errorf("telegram %s HTTP 429: %w", method, ctx.Err())
			case <-timer.C:
			}
			continue
		}

		if out != nil && len(raw) > 0 && resp.StatusCode != http.StatusTooManyRequests {
			if decErr := json.Unmarshal(raw, out); decErr != nil {
				return fmt.Errorf("telegram %s decode (HTTP %d): %w (%s)", method, resp.StatusCode, decErr, truncateSnippet(raw, 180))
			}
		}
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			return fmt.Errorf("telegram %s HTTP %d: %s", method, resp.StatusCode, truncateSnippet(raw, 200))
		}
		return nil
	}
	return fmt.Errorf("telegram %s exhausted retries", method)
}

// ChunkTelegramMessage splits text along double-newline boundaries so each chunk stays <= maxRunes.
func ChunkTelegramMessage(text string, maxRunes int) []string {
	text = strings.TrimSpace(text)
	if text == "" {
		return nil
	}
	if maxRunes <= 0 {
		maxRunes = telegramMaxRunes
	}
	if len([]rune(text)) <= maxRunes {
		return []string{text}
	}

	paragraphs := strings.Split(text, "\n\n")
	var chunks []string
	var cur strings.Builder
	curLen := 0

	flush := func() {
		if cur.Len() > 0 {
			chunks = append(chunks, strings.TrimSpace(cur.String()))
			cur.Reset()
			curLen = 0
		}
	}

	for _, p := range paragraphs {
		p = strings.TrimSpace(p)
		if p == "" {
			continue
		}
		pRunes := []rune(p)
		if len(pRunes) > maxRunes {
			flush()
			lines := strings.Split(p, "\n")
			for _, line := range lines {
				lr := []rune(line)
				for len(lr) > maxRunes {
					part := string(lr[:maxRunes])
					if curLen > 0 {
						flush()
					}
					chunks = append(chunks, strings.TrimSpace(part))
					lr = lr[maxRunes:]
				}
				line = string(lr)
				if curLen > 0 && curLen+1+len(lr) > maxRunes {
					flush()
				}
				if cur.Len() > 0 {
					cur.WriteByte('\n')
					curLen++
				}
				cur.WriteString(line)
				curLen += len(lr)
			}
			continue
		}

		sepLen := 0
		if cur.Len() > 0 {
			sepLen = 2
		}
		if curLen+sepLen+len(pRunes) > maxRunes {
			flush()
			sepLen = 0
		}
		if sepLen > 0 {
			cur.WriteString("\n\n")
			curLen += 2
		}
		cur.WriteString(p)
		curLen += len(pRunes)
	}
	flush()
	return chunks
}

// ChunkTelegramHTML splits Telegram HTML messages along paragraph/line/token boundaries
// using Telegram's parsed UTF-16 text length, entity count, and raw byte safety limits.
func ChunkTelegramHTML(htmlText string, maxVisibleUTF16, maxEntities, maxRawBytes int) []string {
	htmlText = strings.TrimSpace(htmlText)
	if htmlText == "" {
		return nil
	}
	if maxVisibleUTF16 <= 0 {
		maxVisibleUTF16 = telegramMaxVisibleUTF16
	}
	if maxEntities <= 0 {
		maxEntities = telegramMaxEntities
	}
	if maxRawBytes <= 0 {
		maxRawBytes = telegramMaxRawBytes
	}

	vis, ent := measureTelegramHTML(htmlText)
	if vis <= maxVisibleUTF16 && ent <= maxEntities && len(htmlText) <= maxRawBytes {
		return []string{htmlText}
	}

	paragraphs := strings.Split(htmlText, "\n\n")
	var chunks []string
	var cur strings.Builder
	curVis := 0
	curEnt := 0

	flush := func() {
		if cur.Len() > 0 {
			if trimmed := strings.TrimSpace(cur.String()); trimmed != "" {
				chunks = append(chunks, trimmed)
			}
			cur.Reset()
			curVis = 0
			curEnt = 0
		}
	}

	hasUnbalanced := false
	for _, p := range paragraphs {
		if hasUnbalancedHTMLTags(p) {
			hasUnbalanced = true
			break
		}
	}
	if hasUnbalanced {
		return splitOversizedHTMLParagraph(htmlText, maxVisibleUTF16, maxEntities, maxRawBytes)
	}

	for _, p := range paragraphs {
		p = strings.TrimSpace(p)
		if p == "" {
			continue
		}
		pVis, pEnt := measureTelegramHTML(p)
		if pVis > maxVisibleUTF16 || pEnt > maxEntities || len(p) > maxRawBytes {
			flush()
			subChunks := splitOversizedHTMLParagraph(p, maxVisibleUTF16, maxEntities, maxRawBytes)
			chunks = append(chunks, subChunks...)
			continue
		}

		sepVis := 0
		sepBytes := 0
		if cur.Len() > 0 {
			sepVis = 2
			sepBytes = 2
		}
		if curVis+sepVis+pVis > maxVisibleUTF16 || curEnt+pEnt > maxEntities || cur.Len()+sepBytes+len(p) > maxRawBytes {
			flush()
			sepBytes = 0
		}
		if sepBytes > 0 {
			cur.WriteString("\n\n")
			curVis += 2
		}
		cur.WriteString(p)
		curVis += pVis
		curEnt += pEnt
	}
	flush()
	return chunks
}

type htmlTag struct {
	name string
	open string
}

type htmlToken struct {
	raw      string
	isTag    bool
	isClose  bool
	tagName  string
	visUTF16 int
	entities int
	isBreak  bool
}

func hasUnbalancedHTMLTags(s string) bool {
	var stack []htmlTag
	for _, tk := range tokenizeTelegramHTML(s) {
		if !tk.isTag {
			continue
		}
		if !tk.isClose {
			stack = append(stack, htmlTag{name: tk.tagName, open: tk.raw})
			continue
		}
		matched := false
		for i := len(stack) - 1; i >= 0; i-- {
			if stack[i].name == tk.tagName {
				stack = append(stack[:i], stack[i+1:]...)
				matched = true
				break
			}
		}
		if !matched {
			return true
		}
	}
	return len(stack) > 0
}

func splitOversizedHTMLParagraph(p string, maxVisibleUTF16, maxEntities, maxRawBytes int) []string {
	tokens := tokenizeTelegramHTML(p)
	var chunks []string
	var cur strings.Builder
	var stack []htmlTag
	curVis := 0
	curEnt := 0
	hasContent := false

	openOverhead := func(st []htmlTag) int {
		n := 0
		for _, t := range st {
			n += len(t.open)
		}
		return n
	}

	closeOverhead := func(st []htmlTag) int {
		n := 0
		for i := len(st) - 1; i >= 0; i-- {
			n += len(st[i].name) + 3 // </name>
		}
		return n
	}

	emitClose := func(b *strings.Builder, st []htmlTag) {
		for i := len(st) - 1; i >= 0; i-- {
			b.WriteString("</")
			b.WriteString(st[i].name)
			b.WriteByte('>')
		}
	}

	emitOpen := func(b *strings.Builder, st []htmlTag) (int, int) {
		ent := 0
		for _, t := range st {
			b.WriteString(t.open)
			ent++
		}
		return 0, ent
	}

	flushWithStack := func() {
		if !hasContent || cur.Len() == 0 {
			return
		}
		emitClose(&cur, stack)
		if trimmed := strings.TrimSpace(cur.String()); trimmed != "" {
			chunks = append(chunks, trimmed)
		}
		cur.Reset()
		curVis, curEnt = emitOpen(&cur, stack)
		hasContent = false
	}

	// Split into line groups when possible; fall back to token-level splitting on giant lines.
	var lines [][]htmlToken
	var line []htmlToken
	for _, tok := range tokens {
		if tok.raw == "\n" {
			lines = append(lines, line)
			line = nil
			continue
		}
		line = append(line, tok)
	}
	lines = append(lines, line)

	for li, ltoks := range lines {
		lineVis := 0
		lineEnt := 0
		lineRaw := 0
		for _, tk := range ltoks {
			lineVis += tk.visUTF16
			lineEnt += tk.entities
			lineRaw += len(tk.raw)
		}
		nlVis := 0
		nlBytes := 0
		if hasContent && li > 0 {
			nlVis = 1
			nlBytes = 1
		}
		fitsSingleChunk := lineVis <= maxVisibleUTF16 &&
			lineEnt+len(stack) <= maxEntities &&
			lineRaw+openOverhead(stack)+closeOverhead(stack) <= maxRawBytes
		if fitsSingleChunk {
			if hasContent && (curVis+nlVis+lineVis > maxVisibleUTF16 || curEnt+lineEnt > maxEntities || cur.Len()+nlBytes+lineRaw+closeOverhead(stack) > maxRawBytes) {
				flushWithStack()
				nlVis = 0
				nlBytes = 0
			}
			if nlBytes > 0 {
				cur.WriteByte('\n')
				curVis += nlVis
			} else if len(ltoks) == 0 && hasContent && li > 0 {
				cur.WriteByte('\n')
				curVis++
			}
			for _, tk := range ltoks {
				cur.WriteString(tk.raw)
				curVis += tk.visUTF16
				curEnt += tk.entities
				applyTagStack(&stack, tk)
				hasContent = true
			}
			continue
		}

		// Oversized single line: emit token-by-token outside HTML tags/entities.
		if hasContent && li > 0 {
			if curVis+1 > maxVisibleUTF16 || cur.Len()+1+closeOverhead(stack) > maxRawBytes {
				flushWithStack()
			} else {
				cur.WriteByte('\n')
				curVis++
			}
		}
		for ti := 0; ti < len(ltoks); ti++ {
			tk := ltoks[ti]
			nextStackClose := closeOverhead(stack)
			if tk.isTag && !tk.isClose {
				nextStackClose += len(tk.tagName) + 3
			}
			needFlush := hasContent && (curVis+tk.visUTF16 > maxVisibleUTF16 || curEnt+tk.entities > maxEntities || cur.Len()+len(tk.raw)+nextStackClose > maxRawBytes)
			if !needFlush && hasContent && tk.isTag && !tk.isClose {
				lookVis, lookRaw, lookEnt := 0, 0, 0
				for j := ti + 1; j < len(ltoks); j++ {
					nt := ltoks[j]
					lookVis += nt.visUTF16
					lookRaw += len(nt.raw)
					lookEnt += nt.entities
					if tk.tagName == "a" {
						if nt.isTag && nt.isClose && nt.tagName == "a" {
							break
						}
						if lookVis > 64 {
							break
						}
					} else if !nt.isTag {
						break
					}
				}
				if curVis+lookVis > maxVisibleUTF16 || curEnt+tk.entities+lookEnt > maxEntities || cur.Len()+len(tk.raw)+lookRaw+nextStackClose > maxRawBytes {
					needFlush = true
				}
			}
			if needFlush {
				flushWithStack()
			}
			cur.WriteString(tk.raw)
			curVis += tk.visUTF16
			curEnt += tk.entities
			applyTagStack(&stack, tk)
			hasContent = true
		}
	}

	flushWithStack()
	return chunks
}

func applyTagStack(stack *[]htmlTag, tk htmlToken) {
	if !tk.isTag || tk.tagName == "" {
		return
	}
	if !tk.isClose {
		*stack = append(*stack, htmlTag{name: tk.tagName, open: tk.raw})
		return
	}
	for i := len(*stack) - 1; i >= 0; i-- {
		if (*stack)[i].name == tk.tagName {
			*stack = append((*stack)[:i], (*stack)[i+1:]...)
			return
		}
	}
}

func measureTelegramHTML(s string) (visibleUTF16, entities int) {
	for _, tk := range tokenizeTelegramHTML(s) {
		visibleUTF16 += tk.visUTF16
		entities += tk.entities
	}
	return visibleUTF16, entities
}

func tokenizeTelegramHTML(s string) []htmlToken {
	var tokens []htmlToken
	for i := 0; i < len(s); {
		if s[i] == '<' {
			if gt := strings.IndexByte(s[i:], '>'); gt > 0 {
				rawTag := s[i : i+gt+1]
				name, isClose, isEntityTag := parseTelegramHTMLTag(rawTag)
				if name != "" {
					ent := 0
					if !isClose && isEntityTag {
						ent = 1
					}
					tokens = append(tokens, htmlToken{
						raw:      rawTag,
						isTag:    true,
						isClose:  isClose,
						tagName:  name,
						entities: ent,
					})
					i += gt + 1
					continue
				}
			}
		}
		if s[i] == '&' {
			if end, r, ok := parseHTMLEntity(s[i:]); ok {
				tokens = append(tokens, htmlToken{
					raw:      s[i : i+end],
					visUTF16: utf16Len(r),
				})
				i += end
				continue
			}
		}
		r, size := utf8.DecodeRuneInString(s[i:])
		if r == utf8.RuneError && size == 1 {
			tokens = append(tokens, htmlToken{raw: s[i : i+1], visUTF16: 1})
			i++
			continue
		}
		tokens = append(tokens, htmlToken{
			raw:      s[i : i+size],
			visUTF16: utf16Len(r),
			isBreak:  r == ' ' || r == '\t' || r == '\n',
		})
		i += size
	}
	return tokens
}

func parseTelegramHTMLTag(rawTag string) (name string, isClose bool, isEntityTag bool) {
	inner := strings.TrimSpace(strings.TrimSuffix(strings.TrimPrefix(rawTag, "<"), ">"))
	if inner == "" {
		return "", false, false
	}
	if strings.HasPrefix(inner, "/") {
		isClose = true
		inner = strings.TrimSpace(inner[1:])
	}
	if end := strings.IndexAny(inner, " \t\r\n/"); end >= 0 {
		inner = inner[:end]
	}
	name = strings.ToLower(inner)
	switch name {
	case "b", "strong", "i", "em", "u", "ins", "s", "strike", "del", "span", "tg-spoiler", "a", "code", "pre", "blockquote", "tg-emoji", "tg-time":
		return name, isClose, true
	default:
		return "", false, false
	}
}

func parseHTMLEntity(s string) (length int, decoded rune, ok bool) {
	semi := strings.IndexByte(s, ';')
	if semi <= 1 || semi > 12 {
		return 0, 0, false
	}
	body := s[1:semi]
	switch body {
	case "lt":
		return semi + 1, '<', true
	case "gt":
		return semi + 1, '>', true
	case "amp":
		return semi + 1, '&', true
	case "quot":
		return semi + 1, '"', true
	case "apos":
		return semi + 1, '\'', true
	}
	if strings.HasPrefix(body, "#x") || strings.HasPrefix(body, "#X") {
		v, err := strconv.ParseInt(body[2:], 16, 32)
		if err == nil && v > 0 && utf8.ValidRune(rune(v)) {
			return semi + 1, rune(v), true
		}
	} else if strings.HasPrefix(body, "#") {
		v, err := strconv.ParseInt(body[1:], 10, 32)
		if err == nil && v > 0 && utf8.ValidRune(rune(v)) {
			return semi + 1, rune(v), true
		}
	}
	return 0, 0, false
}

func utf16Len(r rune) int {
	if r > 0xFFFF {
		return 2
	}
	return 1
}

func stripTelegramHTML(s string) string {
	var b strings.Builder
	for _, tk := range tokenizeTelegramHTML(s) {
		if tk.isTag {
			continue
		}
		b.WriteString(tk.raw)
	}
	return html.UnescapeString(b.String())
}
