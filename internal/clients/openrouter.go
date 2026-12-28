package clients

import (
	"context"
	"encoding/json"
	"fmt"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode/utf16"
	"unicode/utf8"

	openrouter "github.com/OpenRouterTeam/go-sdk"
	"github.com/OpenRouterTeam/go-sdk/models/components"
	"github.com/OpenRouterTeam/go-sdk/optionalnullable"
	"github.com/FireAnomaly/deploy-watcher/internal/model"
)

const DefaultOpenRouterModel = "openrouter/free"
const DefaultOpenRouterHTTPReferer = "https://github.com/FireAnomaly/deploy-watcher"

const llmEvidencePolicy = "Отделяй наблюдаемые факты от гипотез; неизвестную причину прямо называй неизвестной и указывай, какими проверками её установить. " +
	"Описывай только переданные инциденты: наличие общей ревизии lastApplied у Flux-объектов означает совпадение ревизии, но не доказывает общий сбой или плохой git-коммит. " +
	"Имя ресурса или сервиса (например auth) само по себе не является свидетельством ошибки авторизации; для такого вывода нужны сообщения или метрики отказа доступа. " +
	"Связанные симптомы и предложения детектора не считай доказанной первопричиной или проверенным лечением. " +
	"Не советуй безусловно перезапускать, пересоздавать ресурсы или обновлять версии без подтверждающих данных; сначала предложи безопасные диагностические проверки, а вмешательство — только при обоснованной причине и с условиями применения. "

type OpenRouterClient struct {
	sdk                    *openrouter.OpenRouter
	baseURL                string
	model                  string
	httpReferer            string
	timeout                time.Duration
	maxTokens              int64
	includeEvidenceSamples bool
}

func NewOpenRouterClient(apiKey, baseURL, modelName string, timeout time.Duration, maxTokens int64, includeEvidenceSamples bool) *OpenRouterClient {
	return NewOpenRouterClientWithReferer(apiKey, baseURL, modelName, "", timeout, maxTokens, includeEvidenceSamples)
}

func NewOpenRouterClientWithReferer(apiKey, baseURL, modelName, httpReferer string, timeout time.Duration, maxTokens int64, includeEvidenceSamples bool) *OpenRouterClient {
	if strings.TrimSpace(baseURL) == "" {
		baseURL = "https://openrouter.ai/api/v1"
	}
	baseURL = strings.TrimRight(strings.TrimSpace(baseURL), "/")
	if strings.TrimSpace(modelName) == "" {
		modelName = DefaultOpenRouterModel
	}
	httpReferer = strings.TrimSpace(httpReferer)
	if httpReferer == "" {
		httpReferer = DefaultOpenRouterHTTPReferer
	}
	if timeout <= 0 {
		timeout = 60 * time.Second
	}
	if maxTokens <= 0 {
		maxTokens = 4096
	}

	opts := []openrouter.SDKOption{
		openrouter.WithServerURL(baseURL),
		openrouter.WithTimeout(timeout),
		openrouter.WithXTitle("endministator"),
		openrouter.WithHTTPReferer(httpReferer),
	}
	if apiKey != "" {
		opts = append(opts, openrouter.WithSecurity(apiKey))
	}

	return &OpenRouterClient{
		sdk:                    openrouter.New(opts...),
		baseURL:                baseURL,
		model:                  modelName,
		httpReferer:            httpReferer,
		timeout:                timeout,
		maxTokens:              maxTokens,
		includeEvidenceSamples: includeEvidenceSamples,
	}
}

func (c *OpenRouterClient) HTTPReferer() string {
	return c.httpReferer
}

func (c *OpenRouterClient) Model() string {
	return c.model
}

func (c *OpenRouterClient) BaseURL() string {
	return c.baseURL
}

// AnalyzeReport batches the caller-selected warning/critical incident scope.
// Callers must keep destination scopes separate, including per-incident notes.
func (c *OpenRouterClient) AnalyzeReport(ctx context.Context, incidents []model.Incident) (string, map[string]string, error) {
	var active []model.Incident
	for _, inc := range incidents {
		if inc.Severity == model.SeverityCritical || inc.Severity == model.SeverityWarning {
			active = append(active, inc)
		}
	}
	if len(active) == 0 {
		return "", nil, nil
	}
	if len(active) > 15 {
		active = active[:15]
	}

	prompt := buildBatchReportPrompt(active, c.includeEvidenceSamples, newLLMExportFilter(incidents, c.includeEvidenceSamples))
	systemPrompt := "Ты — русскоязычный SRE-ассистент мониторинга инфраструктуры (Grafana, VictoriaMetrics, Loki, Tempo, Pyroscope, Flux). " +
		"Отвечай ИСКЛЮЧИТЕЛЬНО НА РУССКОМ ЯЗЫКЕ. Не используй английский в пояснениях и выводах (кроме точных имен сервисов, метрик и путей). " +
		llmEvidencePolicy +
		"Верни СТРОГИЙ JSON вида: {\"summary\": \"<2-4 предложения на русском: наблюдения, подтверждённые причины либо явно обозначенные гипотезы>\", \"incidents\": {\"<incident_id>\": \"<1-2 кратких предложения на русском: факты и обоснованный следующий шаг>\"}}."

	raw, err := c.sendChatWithRetry(ctx, c.model, systemPrompt, prompt, components.ChatRequestEffortMinimal, true)
	if err != nil {
		return "", nil, err
	}

	summary, perInc := parseBatchResponse(raw)
	return summary, perInc, nil
}

// AnalyzeIncident runs single-incident RCA analysis.
func (c *OpenRouterClient) AnalyzeIncident(ctx context.Context, inc model.Incident) (string, error) {
	prompt := buildIncidentPrompt(inc, c.includeEvidenceSamples, newLLMExportFilter([]model.Incident{inc}, c.includeEvidenceSamples))
	systemPrompt := "Ты — русскоязычный SRE-ассистент мониторинга. " +
		llmEvidencePolicy +
		"Отвечай ИСКЛЮЧИТЕЛЬНО НА РУССКОМ ЯЗЫКЕ в 3-4 емких пунктах: 1) Что наблюдается и что неизвестно, 2) Масштаб/задетые сервисы, 3) Обоснованный следующий шаг. Без лишних рассуждений."
	return c.sendChatWithRetry(ctx, c.model, systemPrompt, prompt, components.ChatRequestEffortLow, false)
}

// AskQuestion answers a natural-language SRE question grounded in the live report incidents.
func (c *OpenRouterClient) AskQuestion(ctx context.Context, question string, report model.Report) (string, error) {
	var b strings.Builder
	exportText := newLLMExportFilter(report.Incidents, c.includeEvidenceSamples)
	fmt.Fprintf(&b, "Question: %s\n\nCluster State (%s, %d incidents: critical=%d, warning=%d, info=%d):\n\n",
		exportText(strings.TrimSpace(question)), exportText(strings.Join(report.Clusters, ",")),
		report.Stats.TotalIncidents, report.Stats.CriticalCount, report.Stats.WarningCount, report.Stats.InfoCount)
	limit := min(len(report.Incidents), 15)
	if limit > 0 {
		b.WriteString(buildBatchReportPrompt(report.Incidents[:limit], c.includeEvidenceSamples, exportText))
	} else {
		b.WriteString("No active incidents detected.\n")
	}
	systemPrompt := "Ты — русскоязычный дежурный SRE-бот в Telegram. " +
		"Отвечай ИСКЛЮЧИТЕЛЬНО НА РУССКОМ ЯЗЫКЕ, кратко, по делу и строго опираясь на переданную живую телеметрию и инциденты. " +
		llmEvidencePolicy +
		"Не используй Markdown-таблицы; используй обычный текст или списки. Любые выводы пиши по-русски."
	return c.sendChatWithRetry(ctx, c.model, systemPrompt, b.String(), components.ChatRequestEffortLow, false)
}
func (c *OpenRouterClient) sendChatWithRetry(ctx context.Context, modelName, systemPrompt, userPrompt string, initialEffort components.ChatRequestEffort, expectJSON bool) (string, error) {
	text, usedReasoning, finishReason, err := c.sendChat(ctx, modelName, systemPrompt, userPrompt, &initialEffort, c.maxTokens)
	if err != nil && initialEffort == components.ChatRequestEffortMinimal && isEffortRejectedError(err) {
		fallbackEffort := components.ChatRequestEffortLow
		text, usedReasoning, finishReason, err = c.sendChat(ctx, modelName, systemPrompt, userPrompt, &fallbackEffort, c.maxTokens)
	}
	if err != nil {
		return "", err
	}

	truncated := finishReason == string(components.ChatFinishReasonEnumLength) ||
		(expectJSON && (usedReasoning || looksLikeIncompleteJSON(text)))
	if !truncated {
		return text, nil
	}

	retryTokens := min(max(c.maxTokens*2, 8192), 16384)
	if retryTokens == c.maxTokens && initialEffort == components.ChatRequestEffortMinimal {
		return text, nil
	}

	retryEffort := components.ChatRequestEffortMinimal
	retryPrompt := userPrompt
	if expectJSON {
		retryPrompt += "\n\nБудь максимально лаконичным, чтобы JSON-объект завершился полностью без обрыва."
	}
	retryText, retryReasoning, retryFinish, retryErr := c.sendChat(ctx, modelName, systemPrompt, retryPrompt, &retryEffort, retryTokens)
	if retryErr != nil && isEffortRejectedError(retryErr) {
		low := components.ChatRequestEffortLow
		retryText, retryReasoning, retryFinish, retryErr = c.sendChat(ctx, modelName, systemPrompt, retryPrompt, &low, retryTokens)
	}
	if retryErr != nil {
		return text, nil
	}
	if retryText != "" && (!retryReasoning || usedReasoning) {
		if retryFinish != string(components.ChatFinishReasonEnumLength) || len(retryText) > len(text) || (expectJSON && !looksLikeIncompleteJSON(retryText)) {
			return retryText, nil
		}
	}
	return text, nil
}

func isEffortRejectedError(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return (strings.Contains(msg, "400") || strings.Contains(msg, "invalid")) &&
		(strings.Contains(msg, "reasoning") || strings.Contains(msg, "effort"))
}

func (c *OpenRouterClient) sendChat(ctx context.Context, modelName, systemPrompt, userPrompt string, effort *components.ChatRequestEffort, maxTokens int64) (string, bool, string, error) {
	// Best-effort filtering is not a guarantee of complete credential or PII removal.
	// Apply it at the export boundary, covering every prompt field and retry path.
	userPrompt = RedactTelemetry(userPrompt)
	req := components.ChatRequest{
		Model: openrouter.Pointer(modelName),
		Messages: []components.ChatMessages{
			components.CreateChatMessagesSystem(
				components.ChatSystemMessage{
					Role:    components.ChatSystemMessageRoleSystem,
					Content: components.CreateChatSystemMessageContentStr(systemPrompt),
				},
			),
			components.CreateChatMessagesUser(
				components.ChatUserMessage{
					Role: components.ChatUserMessageRoleUser,
					Content: components.CreateChatUserMessageContentStr(
						userPrompt + "\n\nВАЖНО: Ответ дай полностью на русском языке.",
					),
				},
			),
		},
		MaxTokens:   optionalnullable.From(&maxTokens),
		Temperature: optionalnullable.From(openrouter.Pointer(0.1)),
	}
	if effort != nil {
		req.Reasoning = &components.ChatRequestReasoning{
			Effort: optionalnullable.From(effort),
		}
	}

	callCtx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()

	resp, err := c.sdk.Chat.Send(callCtx, req, nil)
	if err != nil {
		return "", false, "", fmt.Errorf("openrouter send to %s (%s): %w", c.baseURL, modelName, err)
	}
	if resp == nil || resp.ChatResult == nil {
		return "", false, "", fmt.Errorf("empty chat completion from openrouter")
	}

	choices := resp.ChatResult.GetChoices()
	if len(choices) == 0 {
		return "", false, "", fmt.Errorf("no completion choices returned by openrouter")
	}

	var finishReason string
	if fr := choices[0].GetFinishReason(); fr != nil {
		finishReason = string(*fr)
	}

	text, usedReasoning := extractAssistantTextWithSource(choices[0].GetMessage())
	if text == "" {
		return "", false, finishReason, fmt.Errorf("openrouter assistant content empty (model=%s)", modelName)
	}
	return text, usedReasoning, finishReason, nil
}

func extractAssistantText(msg components.ChatAssistantMessage) string {
	text, _ := extractAssistantTextWithSource(msg)
	return text
}

func extractAssistantTextWithSource(msg components.ChatAssistantMessage) (string, bool) {
	contentOpt := msg.GetContent()
	if contentVal, isSet := contentOpt[true]; isSet && contentVal != nil {
		if contentVal.Str != nil && strings.TrimSpace(*contentVal.Str) != "" {
			return strings.TrimSpace(*contentVal.Str), false
		}
		if len(contentVal.ArrayOfChatContentItems) > 0 {
			var parts []string
			for _, item := range contentVal.ArrayOfChatContentItems {
				if item.ChatContentText != nil && strings.TrimSpace(item.ChatContentText.Text) != "" {
					parts = append(parts, strings.TrimSpace(item.ChatContentText.Text))
				}
			}
			if len(parts) > 0 {
				return strings.Join(parts, "\n"), false
			}
		}
	}

	// Fallback if a reasoning model exhausted output tokens or placed summary in reasoning fields.
	reasoningOpt := msg.GetReasoning()
	if rVal, isSet := reasoningOpt[true]; isSet && rVal != nil && strings.TrimSpace(*rVal) != "" {
		return strings.TrimSpace(*rVal), true
	}
	for _, rd := range msg.GetReasoningDetails() {
		if rd.ReasoningDetailText != nil {
			if t, ok := rd.ReasoningDetailText.Text[true]; ok && t != nil && strings.TrimSpace(*t) != "" {
				return strings.TrimSpace(*t), true
			}
		}
		if rd.ReasoningDetailSummary != nil && strings.TrimSpace(rd.ReasoningDetailSummary.Summary) != "" {
			return strings.TrimSpace(rd.ReasoningDetailSummary.Summary), true
		}
	}
	return "", false
}

func stripCodeFence(raw string) string {
	cleaned := strings.TrimSpace(raw)
	if strings.HasPrefix(cleaned, "```") {
		if nl := strings.IndexByte(cleaned, '\n'); nl >= 0 {
			cleaned = cleaned[nl+1:]
		} else {
			cleaned = strings.TrimPrefix(cleaned, "```json")
			cleaned = strings.TrimPrefix(cleaned, "```")
		}
	}
	cleaned = strings.TrimSuffix(cleaned, "```")
	return strings.TrimSpace(cleaned)
}

func looksLikeIncompleteJSON(raw string) bool {
	cleaned := stripCodeFence(raw)
	start := strings.IndexByte(cleaned, '{')
	if start < 0 {
		return false
	}
	end := strings.LastIndexByte(cleaned, '}')
	if end <= start {
		return true
	}
	return !json.Valid([]byte(cleaned[start : end+1]))
}

func parseBatchResponse(raw string) (string, map[string]string) {
	cleaned := stripCodeFence(raw)

	// Try extracting complete JSON object even if preceded/followed by prose.
	if start := strings.IndexByte(cleaned, '{'); start >= 0 {
		if end := strings.LastIndexByte(cleaned, '}'); end > start {
			candidate := cleaned[start : end+1]
			var parsed struct {
				Summary   string            `json:"summary"`
				Incidents map[string]string `json:"incidents"`
			}
			if err := json.Unmarshal([]byte(candidate), &parsed); err == nil && (parsed.Summary != "" || len(parsed.Incidents) > 0) {
				return strings.TrimSpace(parsed.Summary), parsed.Incidents
			}
		}
		// Recover gracefully from truncated/incomplete JSON so raw JSON syntax never leaks into reports.
		if summary, perInc, handled := parsePartialBatchJSON(cleaned[start:]); handled {
			return summary, perInc
		}
	}
	// Fallback: return non-JSON markdown/prose cleanly as report-level summary.
	return strings.TrimSpace(cleaned), nil
}

func parsePartialBatchJSON(s string) (string, map[string]string, bool) {
	var summary string
	incidents := map[string]string{}
	sawBatchShape := strings.HasPrefix(strings.TrimSpace(s), "{")

	depth := 0
	inIncidents := false
	expectKey := false
	pendingKey := ""
	haveKey := false
	afterColon := false

	for i := 0; i < len(s); {
		b := s[i]
		switch b {
		case ' ', '\t', '\r', '\n':
			i++
		case '{':
			if depth == 1 && haveKey && pendingKey == "incidents" && afterColon {
				inIncidents = true
				expectKey = true
				haveKey = false
				afterColon = false
			} else if depth == 0 {
				expectKey = true
			}
			depth++
			i++
		case '}':
			if depth == 2 && inIncidents {
				inIncidents = false
			}
			if depth > 0 {
				depth--
			}
			expectKey = false
			haveKey = false
			afterColon = false
			i++
		case ',':
			if (depth == 1 && !inIncidents) || (depth == 2 && inIncidents) {
				expectKey = true
			}
			haveKey = false
			afterColon = false
			i++
		case ':':
			if haveKey {
				afterColon = true
			}
			i++
		case '"':
			val, nextIdx, closed := scanJSONString(s, i)
			i = nextIdx
			if depth == 1 && !inIncidents {
				if expectKey {
					pendingKey = val
					haveKey = closed
					expectKey = false
					afterColon = false
					if val == "summary" || val == "incidents" {
						sawBatchShape = true
					}
				} else if haveKey && afterColon {
					if pendingKey == "summary" {
						sawBatchShape = true
						if closed {
							summary = strings.TrimSpace(val)
						} else {
							summary = trimIncompleteTail(val)
						}
					}
					haveKey = false
					afterColon = false
				}
			} else if depth == 2 && inIncidents {
				if expectKey {
					pendingKey = val
					haveKey = closed
					expectKey = false
					afterColon = false
				} else if haveKey && afterColon {
					if closed && pendingKey != "" && strings.TrimSpace(val) != "" {
						incidents[pendingKey] = strings.TrimSpace(val)
					}
					haveKey = false
					afterColon = false
				}
			}
		default:
			i++
		}
	}

	if !sawBatchShape {
		return "", nil, false
	}
	if len(incidents) == 0 {
		incidents = nil
	}
	return summary, incidents, true
}

func scanJSONString(s string, quoteIdx int) (string, int, bool) {
	var b strings.Builder
	i := quoteIdx + 1
	for i < len(s) {
		c := s[i]
		if c == '"' {
			return b.String(), i + 1, true
		}
		if c == '\\' {
			if i+1 >= len(s) {
				return b.String(), len(s), false
			}
			esc := s[i+1]
			switch esc {
			case '"', '\\', '/':
				b.WriteByte(esc)
				i += 2
			case 'b':
				b.WriteByte('\b')
				i += 2
			case 'f':
				b.WriteByte('\f')
				i += 2
			case 'n':
				b.WriteByte('\n')
				i += 2
			case 'r':
				b.WriteByte('\r')
				i += 2
			case 't':
				b.WriteByte('\t')
				i += 2
			case 'u':
				if i+6 > len(s) {
					return b.String(), len(s), false
				}
				v, err := strconv.ParseUint(s[i+2:i+6], 16, 16)
				if err != nil {
					i += 6
					continue
				}
				r := rune(v)
				if utf16.IsSurrogate(r) && i+12 <= len(s) && s[i+6] == '\\' && s[i+7] == 'u' {
					if v2, err2 := strconv.ParseUint(s[i+8:i+12], 16, 16); err2 == nil {
						combined := utf16.DecodeRune(r, rune(v2))
						if combined != utf8.RuneError {
							b.WriteRune(combined)
							i += 12
							continue
						}
					}
				}
				b.WriteRune(r)
				i += 6
			default:
				b.WriteByte(esc)
				i += 2
			}
			continue
		}
		r, size := utf8.DecodeRuneInString(s[i:])
		if r == utf8.RuneError && size == 1 {
			i++
			continue
		}
		b.WriteRune(r)
		i += size
	}
	return b.String(), len(s), false
}

func trimIncompleteTail(s string) string {
	s = strings.TrimSpace(s)
	if s == "" {
		return ""
	}
	lastRune, _ := utf8.DecodeLastRuneInString(s)
	if lastRune == '.' || lastRune == '!' || lastRune == '?' || lastRune == '…' {
		return s
	}
	if idx := strings.LastIndexAny(s, " \t\n"); idx > len(s)/2 {
		trimmed := strings.TrimRight(s[:idx], " ,;:-—")
		if trimmed != "" {
			return trimmed + "…"
		}
	}
	return s + "…"
}

func truncateRunes(s string, maxRunes int) string {
	s = strings.TrimSpace(s)
	if maxRunes <= 0 {
		return s
	}
	r := []rune(s)
	if len(r) <= maxRunes {
		return s
	}
	return string(r[:maxRunes-1]) + "…"
}

func buildBatchReportPrompt(incidents []model.Incident, includeEvidenceSamples bool, exportText func(string) string) string {
	var b strings.Builder
	fmt.Fprintf(&b, "Analyze these %d infrastructure incidents:\n\n", len(incidents))
	for _, inc := range incidents {
		fmt.Fprintf(&b, "ID: %s | [%s] [%s] cluster=%s | %s\n", exportText(inc.ID), exportText(string(inc.Severity)), exportText(string(inc.Category)), exportText(inc.Cluster), exportText(inc.Title))
		fmt.Fprintf(&b, "Summary: %s\n", truncateRunes(exportText(inc.Summary), 400))
		for _, ev := range inc.RootCause.Evidence {
			if includeEvidenceSamples && len(ev.Samples) > 0 {
				fmt.Fprintf(&b, "Evidence (%s): %s\n", exportText(ev.Signal), truncateRunes(exportText(ev.Samples[0]), 300))
			}
		}
		b.WriteByte('\n')
	}
	return b.String()
}

func buildIncidentPrompt(inc model.Incident, includeEvidenceSamples bool, exportText func(string) string) string {
	var b strings.Builder
	fmt.Fprintf(&b, "Incident Title: %s\n", exportText(inc.Title))
	fmt.Fprintf(&b, "Severity: %s | Category: %s | Cluster: %s\n", exportText(string(inc.Severity)), exportText(string(inc.Category)), exportText(inc.Cluster))
	fmt.Fprintf(&b, "Summary: %s\n", exportText(inc.Summary))
	if inc.RootCause.Service != "" {
		fmt.Fprintf(&b, "Observed Target: %s (%s)\n", exportText(inc.RootCause.Service), exportText(inc.RootCause.Resource))
	}
	if inc.RootCause.Remediation != "" {
		fmt.Fprintf(&b, "Detector Suggested Action (not verified): %s\n", exportText(inc.RootCause.Remediation))
	}

	if len(inc.RootCause.Evidence) > 0 {
		b.WriteString("\nEvidence:\n")
		for _, ev := range inc.RootCause.Evidence {
			fmt.Fprintf(&b, "- Signal: %s", exportText(ev.Signal))
			if ev.CurrentValue != nil {
				fmt.Fprintf(&b, " | Current: %.2f %s", *ev.CurrentValue, exportText(ev.Unit))
			}
			b.WriteByte('\n')
			if includeEvidenceSamples {
				for _, s := range ev.Samples {
					fmt.Fprintf(&b, "  Sample: %s\n", exportText(s))
				}
			}
		}
	}

	if len(inc.Impacted) > 0 {
		fmt.Fprintf(&b, "\nCorrelated Impacted Symptoms (%d):\n", len(inc.Impacted))
		for i, imp := range inc.Impacted {
			if i >= 6 {
				fmt.Fprintf(&b, "- ... and %d more\n", len(inc.Impacted)-6)
				break
			}
			fmt.Fprintf(&b, "- %s: %s\n", exportText(imp.Resource), exportText(imp.Summary))
		}
	}
	return b.String()
}

// Samples can also be copied into summaries or other fields by watchers.
// Remove known samples before redaction and truncation, not just their Evidence entries.
func newLLMExportFilter(incidents []model.Incident, includeEvidenceSamples bool) func(string) string {
	if includeEvidenceSamples {
		return RedactTelemetry
	}
	var samples []string
	collect := func(finding model.Finding) {
		for _, ev := range finding.Evidence {
			for _, sample := range ev.Samples {
				if strings.TrimSpace(sample) != "" {
					samples = append(samples, sample)
				}
			}
		}
	}
	for _, inc := range incidents {
		collect(inc.RootCause)
		for _, impacted := range inc.Impacted {
			collect(impacted)
		}
	}
	if len(samples) == 0 {
		return RedactTelemetry
	}
	// Prefer complete samples over overlapping substrings.
	sort.Slice(samples, func(i, j int) bool { return len(samples[i]) > len(samples[j]) })
	pairs := make([]string, 0, 2*len(samples))
	for _, sample := range samples {
		pairs = append(pairs, sample, "[SAMPLE WITHHELD]")
	}
	replacer := strings.NewReplacer(pairs...)
	return func(text string) string {
		return RedactTelemetry(replacer.Replace(text))
	}
}

// Common credential and PII shapes only; callers must still review exported context.
var llmRedactions = []*regexp.Regexp{
	regexp.MustCompile(`(?is)-----BEGIN [A-Z ]*PRIVATE KEY-----.*?-----END [A-Z ]*PRIVATE KEY-----`),
	regexp.MustCompile(`(?i)\b(?:bearer|basic)\s+[A-Za-z0-9._~+/=-]+`),
	regexp.MustCompile(`(?im)\b(?:set-cookie|cookie)\s*[:=]\s*[^\r\n]+`),
	regexp.MustCompile(`(?i)(?:["']?(?:password|passwd|pwd|secret|client[_-]?secret|token|access[_-]?token|refresh[_-]?token|(?:x[_-]?)?api[_-]?key|session[_-]?id|authorization|cookie|set-cookie)["']?\s*[:=]\s*)(?:"[^"]*"|'[^']*'|[^\s,;]+)`),
	regexp.MustCompile(`(?i)\b[a-z][a-z0-9+.-]*://[^/\s:@]+:[^/\s@]+@`),
	regexp.MustCompile(`\b(?:sk-[A-Za-z0-9_-]+|glsa_[A-Za-z0-9_-]+|gh[pousr]_[A-Za-z0-9_]+|AKIA[A-Z0-9]{16})\b`),
	regexp.MustCompile(`\beyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\b`),
	regexp.MustCompile(`(?i)\b[A-Z0-9._%+-]+@[A-Z0-9.-]+\.[A-Z]{2,}\b`),
	regexp.MustCompile(`\b(?:[0-9]{1,3}\.){3}[0-9]{1,3}\b`),
	// Require an international prefix or explicit area-code grouping: bare
	// numbers and ISO dates are useful telemetry, not necessarily phone numbers.
	regexp.MustCompile(`(?:\+[0-9][0-9 ()-]{8,20}[0-9]|\([0-9]{2,4}\)[ -]?[0-9]{3}[ -]?[0-9]{2}[ -]?[0-9]{2}\b)`),
}

// RedactTelemetry removes common credentials and PII shapes before export.
// It is best effort, not a substitute for selecting safe structured fields.
func RedactTelemetry(text string) string {
	for _, pattern := range llmRedactions {
		text = pattern.ReplaceAllString(text, "[REDACTED]")
	}
	return text
}
