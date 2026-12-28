package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/FireAnomaly/deploy-watcher/internal/bot"
	"github.com/FireAnomaly/deploy-watcher/internal/config"
	"github.com/FireAnomaly/deploy-watcher/internal/engine"
	"github.com/FireAnomaly/deploy-watcher/internal/model"
	"github.com/FireAnomaly/deploy-watcher/internal/notify"
	"github.com/FireAnomaly/deploy-watcher/internal/releases"
)

const version = "0.1.0"

func main() {
	os.Exit(run(os.Args[1:]))
}

func run(args []string) int {
	if len(args) == 0 {
		printUsage()
		return 2
	}

	cmd := args[0]
	if cmd == "-h" || cmd == "--help" || cmd == "help" {
		printUsage()
		return 0
	}
	if cmd == "version" {
		fmt.Printf("endministator %s\n", version)
		return 0
	}

	var selectedWatchers []string
	watchMode := false
	botMode := false
	switch cmd {
	case "check":
		selectedWatchers = nil
	case "helm":
		selectedWatchers = []string{"helm"}
	case "degradation":
		selectedWatchers = []string{"degradation"}
	case "connections":
		selectedWatchers = []string{"connections"}
	case "applications":
		selectedWatchers = []string{"applications"}
	case "releases":
		// handled below after config load
	case "watch":
		watchMode = true
	case "bot":
		botMode = true
	default:
		fmt.Fprintf(os.Stderr, "unknown command %q\n\n", cmd)
		printUsage()
		return 2
	}

	fs := flag.NewFlagSet(cmd, flag.ContinueOnError)
	cfgPath := fs.String("config", "", "path to YAML config file")
	format := fs.String("format", "", "output format: text|markdown|json")
	clustersFlag := fs.String("clusters", "", "comma-separated clusters (overrides config)")
	gitopsDir := fs.String("gitops-dir", "", "optional path to local GitOps repo")
	noUpstream := fs.Bool("no-upstream", false, "skip external Helm/OCI registry freshness lookups")
	doNotify := fs.Bool("notify", false, "dispatch webhook/annotation notifications during one-shot run")
	failOn := fs.String("fail-on", "critical", "exit non-zero on severity: none|warning|critical")
	interval := fs.Duration("interval", 0, "polling interval in watch mode (e.g. 2m)")
	openrouterBaseURL := fs.String("openrouter-base-url", "", "OpenRouter base URL (default: https://openrouter.ai/api/v1)")
	openrouterAPIKey := fs.String("openrouter-api-key", "", "OpenRouter API key (or OPENROUTER_API_KEY env)")
	openrouterModel := fs.String("openrouter-model", "", "OpenRouter model (default: openrouter/free)")
	tgToken := fs.String("tg-token", "", "Telegram bot token (or TELEGRAM_BOT_TOKEN env)")
	tgAPIURL := fs.String("tg-api-url", "", "Telegram Bot API base URL (default: https://api.telegram.org)")
	tgChatID := fs.String("tg-chat-id", "", "Target Telegram chat ID for alerts/allowlist")
	tgThreadID := fs.String("tg-thread-id", "", "Target Telegram topic/thread ID")
	tgProxyURL := fs.String("tgproxy-url", "", "Optional HTTP alert relay (tgproxy) /alert URL for alert push")
	botWatch := fs.Bool("watch", false, "Also run background watch alerts while running `bot`")
	verbose := fs.Bool("verbose", false, "Enable detailed stage-by-stage progress logs to stderr")

	if err := fs.Parse(args[1:]); err != nil {
		return 2
	}

	cfg, err := config.Load(*cfgPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "config error: %v\n", err)
		return 2
	}
	if *format != "" {
		cfg.Notify.StdoutFormat = *format
	}
	if *clustersFlag != "" {
		parts := strings.Split(*clustersFlag, ",")
		var cleaned []string
		for _, p := range parts {
			if p = strings.TrimSpace(p); p != "" {
				cleaned = append(cleaned, p)
			}
		}
		if len(cleaned) > 0 {
			cfg.Agent.Clusters = cleaned
		}
	}
	if *openrouterBaseURL != "" {
		cfg.OpenRouter.BaseURL = *openrouterBaseURL
	}
	if *openrouterAPIKey != "" {
		cfg.OpenRouter.APIKey = *openrouterAPIKey
		cfg.OpenRouter.Enabled = true
	}
	if *openrouterModel != "" {
		cfg.OpenRouter.Model = *openrouterModel
	}
	if *tgToken != "" {
		cfg.Telegram.BotToken = *tgToken
	}
	if *tgAPIURL != "" {
		cfg.Telegram.APIURL = *tgAPIURL
	}
	if *tgChatID != "" {
		cfg.Telegram.ChatID = *tgChatID
	}
	if *tgThreadID != "" {
		cfg.Telegram.ThreadID = *tgThreadID
	}
	if *tgProxyURL != "" {
		cfg.Telegram.TGProxyURL = *tgProxyURL
	}
	if *botWatch {
		cfg.Telegram.WatchOnBot = true
	}
	if cfg.Telegram.BotToken != "" && (cfg.Telegram.ChatID != "" || cfg.Telegram.TGProxyURL != "") {
		cfg.Telegram.Enabled = true
	}
	if *gitopsDir != "" {
		cfg.Helm.GitOpsRepoPath = *gitopsDir
	}
	if *noUpstream {
		cfg.Helm.CheckUpstream = false
	}
	if *interval > 0 {
		cfg.Agent.Interval = config.Duration{Duration: *interval}
	}

	arsenal := engine.BuildArsenal(cfg)
	eng, err := engine.New(cfg, arsenal, selectedWatchers)
	if err != nil {
		fmt.Fprintf(os.Stderr, "init error: %v\n", err)
		return 2
	}
	if *verbose || watchMode {
		eng.SetVerbose(true)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if cmd == "releases" {
		runCtx, cancel := context.WithTimeout(ctx, 2*time.Minute)
		defer cancel()
		tr := releases.NewTracker(cfg, arsenal)
		res, err := tr.Step(runCtx, time.Now().UTC())
		if err != nil {
			fmt.Fprintf(os.Stderr, "releases error: %v\n", err)
			return 2
		}
		fmt.Printf("releases: detected=%d applied=%d reported=%d alerts=%d active=%d errors=%d\n",
			res.Detected, res.Applied, res.Reported, res.Alerts, res.ActiveCnt, len(res.Errors))
		return 0
	}

	if botMode {
		tgBot := bot.NewTelegramBot(cfg, arsenal, arsenal.Telegram)
		if err := tgBot.Run(ctx, cfg.Telegram.WatchOnBot); err != nil {
			fmt.Fprintf(os.Stderr, "telegram bot error: %v\n", err)
			return 2
		}
		return 0
	}

	if watchMode {
		eng.Watch(ctx, func(report model.Report, _ []model.Incident) {
			renderReport(cfg.Notify.StdoutFormat, report)
		})
		return 0
	}

	runCtx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()

	report, _ := eng.RunOnce(runCtx, time.Now().UTC(), *doNotify)
	renderReport(cfg.Notify.StdoutFormat, report)

	return exitCodeForReport(report, *failOn)
}

func renderReport(format string, report model.Report) {
	switch strings.ToLower(strings.TrimSpace(format)) {
	case "json":
		raw, err := notify.RenderJSON(report)
		if err != nil {
			fmt.Fprintf(os.Stderr, "render json error: %v\n", err)
			return
		}
		fmt.Println(string(raw))
	case "markdown", "md":
		fmt.Print(notify.RenderMarkdown(report))
	default:
		fmt.Print(notify.RenderText(report))
	}
}

func exitCodeForReport(report model.Report, failOn string) int {
	// Severity filtering cannot turn an incomplete/failed check into success.
	if len(report.Errors) > 0 {
		return 3
	}
	switch strings.ToLower(strings.TrimSpace(failOn)) {
	case "none", "":
		return 0
	case "warning":
		if report.Stats.CriticalCount > 0 {
			return 2
		}
		if report.Stats.WarningCount > 0 {
			return 1
		}
		return 0
	default: // critical
		if report.Stats.CriticalCount > 0 {
			return 2
		}
		return 0
	}
}

func printUsage() {
	fmt.Print(`endministator — Grafana/VictoriaMetrics/Loki/Tempo/Pyroscope monitoring agent

Usage:
  endministator <command> [flags]

Commands:
  check         Run all enabled watchers (helm, degradation, connections, applications)
  helm          Check Helm chart freshness, Flux readiness, and GitOps drift
  degradation   Check node/pod/workload/stack/RED degradation
  connections   Detect sharp spikes in connection-related errors (metrics + Loki)
  applications  Check explicitly configured application errors and telemetry (opt-in)
  watch         Run continuous control loop with cooldown deduplication and webhook/Telegram notify
  bot           Run interactive Telegram bot (/check, /helm, /degradation, /connections, /applications, /status, /ask)
  version       Print version
Flags:
  --config <path>       YAML config file (env: GRAFANA_URL, GRAFANA_TOKEN, VICTORIAMETRICS_URL, LOKI_URL)
  --format <fmt>        text | markdown | json (default from config)
  --clusters <list>     Comma-separated clusters (e.g. production,dev)
  --gitops-dir <path>   Local GitOps directory for GitOps vs cluster drift checks
  --no-upstream         Skip external Helm index.yaml / OCI registry checks
  --notify              Dispatch webhook/annotations during one-shot run
  --fail-on <level>     none | warning | critical (default: critical)
  --interval <dur>      Loop interval in watch mode (e.g. 2m)
  --openrouter-api-key  OpenRouter API key (or OPENROUTER_API_KEY env)
  --openrouter-base-url OpenRouter endpoint (default: https://openrouter.ai/api/v1)
  --openrouter-model    Model identifier (default: openrouter/free)
  --tg-token            Telegram bot token (or TELEGRAM_BOT_TOKEN env)
  --tg-api-url          Telegram Bot API URL (or TELEGRAM_API_URL env)
  --tg-chat-id          Telegram chat ID (or TELEGRAM_CHAT_ID env)
  --tg-thread-id        Telegram supergroup topic/thread ID
  --tgproxy-url         Optional HTTP alert relay (tgproxy) /alert URL
  --watch               Enable background watch push alerts in bot mode
  --verbose             Print detailed stage/watcher/LLM/Telegram logs to stderr
`)
}
