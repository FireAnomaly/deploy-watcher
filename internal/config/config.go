package config

import (
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

// DeliveryMode controls how a detector or rule routes its findings.
type DeliveryMode string

const (
	ModeRealtime   DeliveryMode = "realtime"
	ModeDigest     DeliveryMode = "digest"
	ModeOff        DeliveryMode = "off"
	ModeEnrichment DeliveryMode = "enrichment"
	ModeWeekly     DeliveryMode = "weekly"
)

func normalizeMode(m DeliveryMode) DeliveryMode {
	return DeliveryMode(strings.ToLower(strings.TrimSpace(string(m))))
}

func validMode(m DeliveryMode, allowed ...DeliveryMode) bool {
	if m == "" {
		return true
	}
	for _, a := range allowed {
		if m == a {
			return true
		}
	}
	return false
}

type Config struct {
	Grafana      GrafanaConfig      `yaml:"grafana"`
	Direct       DirectConfig       `yaml:"direct"`
	Agent        AgentConfig        `yaml:"agent"`
	Helm         HelmConfig         `yaml:"helm"`
	Degradation  DegradationConfig  `yaml:"degradation"`
	Connections  ConnectionsConfig  `yaml:"connections"`
	Applications ApplicationsConfig `yaml:"applications"`
	Releases     ReleasesConfig     `yaml:"releases"`
	Notify       NotifyConfig       `yaml:"notify"`
	Digest       DigestConfig       `yaml:"digest"`
	Deployments  DeploymentsConfig  `yaml:"deployments"`
	OpenRouter   OpenRouterConfig   `yaml:"openrouter"`
	Telegram     TelegramConfig     `yaml:"telegram"`
}

type GrafanaConfig struct {
	URL         string            `yaml:"url"`
	Token       string            `yaml:"token"`
	Timeout     Duration          `yaml:"timeout"`
	Datasources DatasourcesConfig `yaml:"datasources"`
}

type DatasourcesConfig struct {
	PrometheusUID string `yaml:"prometheus_uid"`
	LokiUID       string `yaml:"loki_uid"`
	TempoUID      string `yaml:"tempo_uid"`
	PyroscopeUID  string `yaml:"pyroscope_uid"`
}

type DirectConfig struct {
	VictoriaMetricsURL string `yaml:"victoriametrics_url"`
	LokiURL            string `yaml:"loki_url"`
	TempoURL           string `yaml:"tempo_url"`
	PyroscopeURL       string `yaml:"pyroscope_url"`
}

type AgentConfig struct {
	Interval  Duration `yaml:"interval"`
	Clusters  []string `yaml:"clusters"`
	StateFile string   `yaml:"state_file"`
	Cooldown  Duration `yaml:"cooldown"`
}

type HelmConfig struct {
	Enabled                bool                      `yaml:"enabled"`
	Mode                   DeliveryMode              `yaml:"mode"`
	CheckUpstream          bool                      `yaml:"check_upstream"`
	UpstreamMode           DeliveryMode              `yaml:"upstream_mode"`
	UpstreamDigestInterval Duration                  `yaml:"upstream_digest_interval"`
	UpstreamDigestThreadID string                    `yaml:"upstream_digest_thread_id"`
	DriftMode              DeliveryMode              `yaml:"drift_mode"`
	GitOpsRepoPath         string                    `yaml:"gitops_repo_path"`
	GitOpsRepoURL          string                    `yaml:"gitops_repo_url"`
	GitOpsRepoDir          string                    `yaml:"gitops_repo_dir"`
	GitOpsRepoRef          string                    `yaml:"gitops_repo_ref"`
	GitOpsClusters         []string                  `yaml:"gitops_clusters"`
	CompareClusters        bool                      `yaml:"compare_clusters"`
	Repositories           []HelmRepoConfig          `yaml:"repositories"`
	PinnedCharts           map[string]PinnedChartCfg `yaml:"pinned_charts"`
	UnknownFor             Duration                  `yaml:"unknown_for"`
	// NotReadyFor holds warning delivery for ready=False objects whose error
	// text looks transient (rollout in progress) or is unavailable.
	NotReadyFor Duration `yaml:"not_ready_for"`
	// EscalateAfter escalates a continuously not-ready object to critical.
	// 0 disables escalation.
	EscalateAfter     Duration               `yaml:"escalate_after"`
	SeverityOverrides []HelmSeverityOverride `yaml:"severity_overrides"`
}

func (c HelmConfig) EffectiveMode() DeliveryMode {
	if !c.Enabled {
		return ModeOff
	}
	if m := normalizeMode(c.Mode); m != "" {
		return m
	}
	return ModeRealtime
}

func (c HelmConfig) EffectiveUpstreamMode() DeliveryMode {
	if !c.Enabled || !c.CheckUpstream {
		return ModeOff
	}
	if m := normalizeMode(c.UpstreamMode); m != "" {
		return m
	}
	return ModeRealtime
}

func (c HelmConfig) EffectiveDriftMode() DeliveryMode {
	if !c.Enabled {
		return ModeOff
	}
	if m := normalizeMode(c.DriftMode); m != "" {
		return m
	}
	return ModeRealtime
}

// HelmSeverityOverride reclassifies not-ready Flux findings for a
// cluster/namespace/kind scope, e.g. dev infra objects downgraded to warning.
type HelmSeverityOverride struct {
	Cluster    string   `yaml:"cluster"`
	Namespaces []string `yaml:"namespaces"` // "name" requires, "!name" excludes; empty = any
	Kinds      []string `yaml:"kinds"`      // empty = any Flux kind
	Severity   string   `yaml:"severity"`   // critical | warning | info
	HoldFor    Duration `yaml:"hold_for"`
}

type HelmRepoConfig struct {
	Name     string `yaml:"name"`
	Type     string `yaml:"type"` // helm | oci
	URL      string `yaml:"url"`
	Username string `yaml:"username"`
	Password string `yaml:"password"`
}

type PinnedChartCfg struct {
	Version string `yaml:"version"`
	Reason  string `yaml:"reason"`
}

type NodeDiskIgnoreRule struct {
	Instance        string `yaml:"instance"`
	MountpointRegex string `yaml:"mountpoint_regex"`
}

type DegradationConfig struct {
	Enabled               bool                    `yaml:"enabled"`
	Mode                  DeliveryMode            `yaml:"mode"`
	DefaultRuleMode       DeliveryMode            `yaml:"default_rule_mode"`
	RuleModes             map[string]DeliveryMode `yaml:"rule_modes"`
	Lookback              Duration                `yaml:"lookback"`
	NodeCPUWarnPct        float64                 `yaml:"node_cpu_warn_pct"`
	NodeMemWarnPct        float64                 `yaml:"node_mem_warn_pct"`
	NodeDiskWarnPct       float64                 `yaml:"node_disk_warn_pct"`
	NodeDiskIgnore        []NodeDiskIgnoreRule    `yaml:"node_disk_ignore"`
	ConntrackWarnPct      float64                 `yaml:"conntrack_warn_pct"`
	PVCWarnPct            float64                 `yaml:"pvc_warn_pct"`
	CPUThrottleWarnPct    float64                 `yaml:"cpu_throttle_warn_pct"`
	GRPCErrorRateWarnPct  float64                 `yaml:"grpc_error_rate_warn_pct"`
	GRPCP95WarnSec        float64                 `yaml:"grpc_p95_warn_sec"`
	GRPCAnomalyMultiplier float64                 `yaml:"grpc_anomaly_multiplier"`
	GRPCAnomalyMinSec     float64                 `yaml:"grpc_anomaly_min_sec"`
	GRPCMinRPS            float64                 `yaml:"grpc_min_rps"`
	HTTP5xxRateWarnPct    float64                 `yaml:"http_5xx_rate_warn_pct"`
	EnrichWithTraces      bool                    `yaml:"enrich_with_traces"`
	EnrichWithProfiles    bool                    `yaml:"enrich_with_profiles"`
	SustainFor            Duration                `yaml:"sustain_for"`
}

func (c DegradationConfig) RuleMode(stage string) DeliveryMode {
	if !c.Enabled || normalizeMode(c.Mode) == ModeOff {
		return ModeOff
	}
	if m := normalizeMode(c.RuleModes[stage]); m != "" {
		return m
	}
	if m := normalizeMode(c.DefaultRuleMode); m != "" {
		return m
	}
	if m := normalizeMode(c.Mode); m != "" {
		return m
	}
	return ModeRealtime
}

type ConnectionsConfig struct {
	Enabled        bool         `yaml:"enabled"`
	Mode           DeliveryMode `yaml:"mode"`
	BaselineWindow Duration     `yaml:"baseline_window"`
	CurrentWindow  Duration     `yaml:"current_window"`
	Step           Duration     `yaml:"step"`
	ZWarn          float64      `yaml:"zscore_warn"`
	ZCrit          float64      `yaml:"zscore_crit"`
	RatioWarn      float64      `yaml:"ratio_warn"`
	RatioCrit      float64      `yaml:"ratio_crit"`
	LokiEnabled      bool              `yaml:"loki_enabled"`
	LokiNamespaces   []string          `yaml:"loki_namespaces"`
	KafkaBrokerHosts map[string]string `yaml:"kafka_broker_hosts"`
	// MaxBaselinePoints caps the number of range steps per signal. Larger
	// windows are queried with a coarser effective step to bound query cost.
	MaxBaselinePoints int `yaml:"max_baseline_points"`
	// QueryBackoff skips a failing signal for this long instead of retrying an
	// expensive query on every scan; 0 disables the backoff.
	QueryBackoff Duration `yaml:"query_backoff"`
	// LivenessWindow bounds how old the newest raw sample of a signal's
	// counters may be before its spike is discarded. rate() extrapolates the
	// final samples of a series that stopped being scraped (deleted pod,
	// unreachable exporter) until staleness expires, so a spike computed on
	// such a series is not observed activity.
	LivenessWindow Duration `yaml:"liveness_window"`
}

func (c ConnectionsConfig) EffectiveMode() DeliveryMode {
	if !c.Enabled {
		return ModeOff
	}
	if m := normalizeMode(c.Mode); m != "" {
		return m
	}
	return ModeRealtime
}

// ReleasesConfig configures GitOps commit tracking and PostPushDiff analysis.
type ReleasesConfig struct {
	Enabled              bool     `yaml:"enabled"`
	Clusters             []string `yaml:"clusters"`
	DefaultAppsNamespace string   `yaml:"default_apps_namespace"`
	StateFile            string   `yaml:"state_file"`
	ThreadID            string   `yaml:"thread_id"`
	NotifyOnOK          bool     `yaml:"notify_on_ok"`
	ApplyTimeout        Duration `yaml:"apply_timeout"`
	FastCheckAt         Duration `yaml:"fast_check_at"`
	FullCheckAt         Duration `yaml:"full_check_at"`
	BaselineStart       Duration `yaml:"baseline_start"`
	BaselineEnd         Duration `yaml:"baseline_end"`
	PostStart           Duration `yaml:"post_start"`
	LogSpikeRatio       float64  `yaml:"log_spike_ratio"`
	LogSpikeMinCount    int      `yaml:"log_spike_min_count"`
	LogHistoryRetention Duration `yaml:"log_history_retention"`
	LogMaxEntries       int      `yaml:"log_max_entries"`
	ErrorRateRatio      float64  `yaml:"error_rate_ratio"`
	ErrorRateMinRPS     float64  `yaml:"error_rate_min_rps"`
	LatencyRatioPct     float64  `yaml:"latency_ratio_pct"`
	LatencyMinDeltaMs   float64  `yaml:"latency_min_delta_ms"`
	LatencyMinRPS       float64  `yaml:"latency_min_rps"`
	MemoryGrowthWarnPct float64  `yaml:"memory_growth_warn_pct"`
	MemoryGrowthMinMB   float64  `yaml:"memory_growth_min_mb"`
}

type NotifyConfig struct {
	StdoutFormat            string `yaml:"stdout_format"`
	WebhookURL              string `yaml:"webhook_url"`
	TelegramThreadID        string `yaml:"telegram_thread_id"`
	TelegramChatID          string `yaml:"telegram_chat_id"`
	TelegramBotToken        string `yaml:"telegram_bot_token"`
	GrafanaAnnotateIncident bool   `yaml:"grafana_annotate_incidents"`
	IncludeMaintenance      bool   `yaml:"include_maintenance"`
}

// DigestConfig controls the periodic infrastructure + error-log summary.
// The digest is independent of incident cooldown: it is sent on schedule even
// when nothing new fired.
type DigestConfig struct {
	Enabled  bool     `yaml:"enabled"`
	Interval Duration `yaml:"interval"`
	// Clusters selects which per-cluster digests are sent. Each report carries
	// the incidents/checks of one cluster and Loki errors for the same cluster
	// label. Empty inherits agent.clusters.
	Clusters  []string `yaml:"clusters"`
	Lookback  Duration `yaml:"lookback"`
	MaxGroups int      `yaml:"max_groups"`
	// ThreadID overrides telegram.thread_id for digest messages.
	ThreadID string `yaml:"thread_id"`
	// IncludeLogSamples shows sampled error-log texts in the digest and sends
	// them to OpenRouter for analysis. Redaction remains best effort, never a
	// guarantee.
	IncludeLogSamples bool `yaml:"include_log_samples"`
	// SampleGroups and SamplesPerGroup bound the extra Loki queries: the top
	// error groups are sampled, not every production error stream.
	SampleGroups    int `yaml:"sample_groups"`
	SamplesPerGroup int `yaml:"samples_per_group"`
}

// DeploymentsConfig controls the single pinned Telegram deploy board. The
// message is edited in place and pinned on first delivery.
type DeploymentsConfig struct {
	Enabled   bool     `yaml:"enabled"`
	Interval  Duration `yaml:"interval"`
	ThreadID  string   `yaml:"thread_id"`
	StateFile string   `yaml:"state_file"`
	MaxItems  int      `yaml:"max_items"`
}

type OpenRouterConfig struct {
	Enabled     bool     `yaml:"enabled"`
	BaseURL     string   `yaml:"base_url"` // Default: https://openrouter.ai/api/v1 (or custom proxy)
	APIKey      string   `yaml:"api_key"`  // Can be set via OPENROUTER_API_KEY
	Model       string   `yaml:"model"`    // Default: deepseek/deepseek-chat:free (DeepSeek v4 / v3 Flash Free)
	HTTPReferer string   `yaml:"http_referer"`
	Timeout     Duration `yaml:"timeout"`
	// IncludeEvidenceSamples opts raw telemetry samples into best-effort redacted LLM context.
	IncludeEvidenceSamples bool  `yaml:"include_evidence_samples"`
	MaxTokens              int64 `yaml:"max_tokens"`
}

type TelegramConfig struct {
	Enabled        bool              `yaml:"enabled"`
	BotToken       string            `yaml:"bot_token"`
	APIURL         string            `yaml:"api_url"`     // Default: https://api.telegram.org (or custom Telegram API proxy)
	TGProxyURL     string            `yaml:"tgproxy_url"` // Optional: http://tgproxy:8080/alert (for push alerts via custom HTTP alert relay / tgproxy)
	ChatID         string            `yaml:"chat_id"`     // Target chat/supergroup ID
	ThreadID       string            `yaml:"thread_id"`   // Default topic ID in supergroup
	ThreadIDs      map[string]string `yaml:"thread_ids"`  // Optional category routing: helm, degradation, connection
	AllowedChatIDs []int64           `yaml:"allowed_chat_ids"`
	AllowAllChats  bool              `yaml:"allow_all_chats"`
	PollTimeout    Duration          `yaml:"poll_timeout"`
	WatchOnBot     bool              `yaml:"watch_on_bot"`
	// RichMessages sends alert digests as one sendRichMessage (32k chars)
	// instead of chunked sendMessage; falls back automatically when the
	// Bot API endpoint does not know the method.
	RichMessages bool `yaml:"rich_messages"`
}

type Duration struct {
	time.Duration
}

func (d *Duration) UnmarshalYAML(value *yaml.Node) error {
	var raw string
	if err := value.Decode(&raw); err != nil {
		return err
	}
	raw = strings.TrimSpace(raw)
	if raw == "" {
		d.Duration = 0
		return nil
	}
	parsed, err := time.ParseDuration(raw)
	if err != nil {
		return fmt.Errorf("invalid duration %q: %w", raw, err)
	}
	d.Duration = parsed
	return nil
}

func Default() Config {
	return Config{
		Grafana: GrafanaConfig{
			URL:     "http://localhost:3000",
			Timeout: Duration{20 * time.Second},
			Datasources: DatasourcesConfig{
				PrometheusUID: "prometheus",
				LokiUID:       "loki",
				TempoUID:      "tempo",
				PyroscopeUID:  "pyroscope",
			},
		},
		Agent: AgentConfig{
			Interval:  Duration{2 * time.Minute},
			Clusters:  []string{"production", "dev"},
			StateFile: ".endministator-state.json",
			Cooldown:  Duration{1 * time.Hour},
		},
		Helm: HelmConfig{
			Enabled:                true,
			CheckUpstream:          true,
			UpstreamDigestInterval: Duration{168 * time.Hour},
			GitOpsClusters:         []string{"production", "dev"},
			CompareClusters:        true,
			UnknownFor:             Duration{5 * time.Minute},
			NotReadyFor:            Duration{10 * time.Minute},
			EscalateAfter:          Duration{30 * time.Minute},
		},
		Degradation: DegradationConfig{
			Enabled:               true,
			Lookback:              Duration{24 * time.Hour},
			NodeCPUWarnPct:        85,
			NodeMemWarnPct:        90,
			NodeDiskWarnPct:       85,
			ConntrackWarnPct:      80,
			PVCWarnPct:            85,
			CPUThrottleWarnPct:    25,
			GRPCErrorRateWarnPct:  5,
			GRPCP95WarnSec:        2.0,
			GRPCAnomalyMultiplier: 3.0,
			GRPCAnomalyMinSec:     0.5,
			GRPCMinRPS:            0.1,
			HTTP5xxRateWarnPct:    5,
			EnrichWithTraces:      true,
			EnrichWithProfiles:    true,
			SustainFor:            Duration{5 * time.Minute},
		},
		Connections: ConnectionsConfig{
			Enabled:           true,
			BaselineWindow:    Duration{1 * time.Hour},
			CurrentWindow:     Duration{10 * time.Minute},
			Step:              Duration{5 * time.Minute},
			MaxBaselinePoints: 60,
			QueryBackoff:      Duration{10 * time.Minute},
			LivenessWindow:    Duration{2 * time.Minute},
			ZWarn:             3.5,
			ZCrit:             6.0,
			RatioWarn:         3.0,
			RatioCrit:         5.0,
			LokiEnabled:       true,
			LokiNamespaces:    []string{"default", "ingress-nginx", "flux-system"},
		},
		Applications: defaultApplications(),
		Releases: ReleasesConfig{
			Enabled:              false,
			DefaultAppsNamespace: "default",
			NotifyOnOK:           true,
			ApplyTimeout:        Duration{5 * time.Minute},
			FastCheckAt:         Duration{5 * time.Minute},
			FullCheckAt:         Duration{20 * time.Minute},
			BaselineStart:       Duration{35 * time.Minute},
			BaselineEnd:         Duration{5 * time.Minute},
			PostStart:           Duration{2 * time.Minute},
			LogSpikeRatio:       3.0,
			LogSpikeMinCount:    5,
			LogHistoryRetention: Duration{168 * time.Hour},
			LogMaxEntries:       1000,
			ErrorRateRatio:      2.5,
			ErrorRateMinRPS:     0.02,
			LatencyRatioPct:     40.0,
			LatencyMinDeltaMs:   20.0,
			LatencyMinRPS:       0.05,
			MemoryGrowthWarnPct: 25.0,
			MemoryGrowthMinMB:   32.0,
		},
		Notify: NotifyConfig{
			StdoutFormat: "text",
		},
		Digest: DigestConfig{
			Interval:        Duration{time.Hour},
			Lookback:        Duration{time.Hour},
			MaxGroups:       20,
			SampleGroups:    5,
			SamplesPerGroup: 2,
		},
		Deployments: DeploymentsConfig{
			Interval: Duration{2 * time.Minute},
			MaxItems: 20,
		},
		OpenRouter: OpenRouterConfig{
			Enabled:     false,
			BaseURL:     "https://openrouter.ai/api/v1",
			Model:       "openrouter/free",
			HTTPReferer: "https://github.com/FireAnomaly/deploy-watcher",
			Timeout:     Duration{60 * time.Second},
			MaxTokens:   4096,
		},
		Telegram: TelegramConfig{
			Enabled:      false,
			APIURL:       "https://api.telegram.org",
			PollTimeout:  Duration{25 * time.Second},
			RichMessages: true,
		},
	}
}

var envPattern = regexp.MustCompile(`\$\{([A-Za-z_][A-Za-z0-9_]*)(?::-([^}]*))?\}`)

func expandEnv(raw string) string {
	return envPattern.ReplaceAllStringFunc(raw, func(match string) string {
		parts := envPattern.FindStringSubmatch(match)
		if len(parts) < 2 {
			return match
		}
		name := parts[1]
		defVal := ""
		if len(parts) >= 3 {
			defVal = parts[2]
		}
		if v, ok := os.LookupEnv(name); ok && v != "" {
			return v
		}
		return defVal
	})
}

func Load(path string) (Config, error) {
	cfg := Default()
	if strings.TrimSpace(path) == "" {
		applyEnvOverrides(&cfg)
		return cfg, cfg.Validate()
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return Config{}, fmt.Errorf("read config %s: %w", path, err)
	}
	expanded := expandEnv(string(data))
	if err := yaml.Unmarshal([]byte(expanded), &cfg); err != nil {
		return Config{}, fmt.Errorf("parse config %s: %w", path, err)
	}
	applyEnvOverrides(&cfg)
	if err := cfg.Validate(); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

func applyEnvOverrides(cfg *Config) {
	if v := strings.TrimSpace(os.Getenv("GRAFANA_URL")); v != "" {
		cfg.Grafana.URL = v
	}
	if v := strings.TrimSpace(os.Getenv("GRAFANA_TOKEN")); v != "" && cfg.Grafana.Token == "" {
		cfg.Grafana.Token = v
	}
	if v := strings.TrimSpace(os.Getenv("VICTORIAMETRICS_URL")); v != "" {
		cfg.Direct.VictoriaMetricsURL = v
	}
	if v := strings.TrimSpace(os.Getenv("LOKI_URL")); v != "" {
		cfg.Direct.LokiURL = v
	}
	if v := strings.TrimSpace(os.Getenv("TEMPO_URL")); v != "" {
		cfg.Direct.TempoURL = v
	}
	if v := strings.TrimSpace(os.Getenv("PYROSCOPE_URL")); v != "" {
		cfg.Direct.PyroscopeURL = v
	}
	if v := strings.TrimSpace(os.Getenv("OPENROUTER_API_KEY")); v != "" && cfg.OpenRouter.APIKey == "" {
		cfg.OpenRouter.APIKey = v
	}
	if v := strings.TrimSpace(os.Getenv("OPENROUTER_BASE_URL")); v != "" {
		cfg.OpenRouter.BaseURL = v
	}
	if v := strings.TrimSpace(os.Getenv("OPENROUTER_MODEL")); v != "" {
		cfg.OpenRouter.Model = v
	}
	if v := strings.TrimSpace(os.Getenv("TELEGRAM_BOT_TOKEN")); v != "" && cfg.Telegram.BotToken == "" {
		cfg.Telegram.BotToken = v
	}
	if v := strings.TrimSpace(os.Getenv("TELEGRAM_API_URL")); v != "" {
		cfg.Telegram.APIURL = v
	}
	if v := strings.TrimSpace(os.Getenv("TELEGRAM_CHAT_ID")); v != "" && cfg.Telegram.ChatID == "" {
		cfg.Telegram.ChatID = v
	}
	if v := strings.TrimSpace(os.Getenv("TELEGRAM_THREAD_ID")); v != "" && cfg.Telegram.ThreadID == "" {
		cfg.Telegram.ThreadID = v
	}
	if v := strings.TrimSpace(os.Getenv("TGPROXY_URL")); v != "" && cfg.Telegram.TGProxyURL == "" {
		cfg.Telegram.TGProxyURL = v
	}
	if cfg.Telegram.BotToken != "" && (cfg.Telegram.ChatID != "" || cfg.Telegram.TGProxyURL != "") {
		cfg.Telegram.Enabled = true
	}
	if cfg.Notify.TelegramBotToken == "" {
		cfg.Notify.TelegramBotToken = cfg.Telegram.BotToken
	}
	if cfg.Notify.TelegramChatID == "" {
		cfg.Notify.TelegramChatID = cfg.Telegram.ChatID
	}
	if cfg.Notify.TelegramThreadID == "" {
		cfg.Notify.TelegramThreadID = cfg.Telegram.ThreadID
	}
}

func expandHome(path string) string {
	if path == "~" {
		if home, err := os.UserHomeDir(); err == nil {
			return home
		}
		return path
	}
	if strings.HasPrefix(path, "~/") {
		if home, err := os.UserHomeDir(); err == nil {
			return filepath.Join(home, strings.TrimPrefix(path, "~/"))
		}
	}
	return path
}

func normalizeDigestClusters(in []string) []string {
	seen := make(map[string]bool, len(in))
	out := make([]string, 0, len(in))
	for _, raw := range in {
		cluster := strings.TrimSpace(raw)
		if cluster == "" || seen[cluster] {
			continue
		}
		seen[cluster] = true
		out = append(out, cluster)
	}
	return out
}

func (c *Config) Validate() error {
	if c.Helm.UnknownFor.Duration < 0 || c.Degradation.SustainFor.Duration < 0 {
		return fmt.Errorf("helm.unknown_for and degradation.sustain_for must not be negative")
	}
	if c.Helm.NotReadyFor.Duration < 0 || c.Helm.EscalateAfter.Duration < 0 {
		return fmt.Errorf("helm.not_ready_for and helm.escalate_after must not be negative")
	}
	c.Helm.GitOpsRepoPath = strings.TrimSpace(c.Helm.GitOpsRepoPath)
	c.Helm.GitOpsRepoURL = strings.TrimSpace(c.Helm.GitOpsRepoURL)
	c.Helm.GitOpsRepoDir = strings.TrimSpace(c.Helm.GitOpsRepoDir)
	c.Helm.GitOpsRepoRef = strings.TrimSpace(c.Helm.GitOpsRepoRef)
	if c.Helm.GitOpsRepoURL != "" {
		if c.Helm.GitOpsRepoPath != "" {
			return fmt.Errorf("set either helm.gitops_repo_path or helm.gitops_repo_url, not both")
		}
		if c.Helm.GitOpsRepoDir == "" {
			cacheDir, err := os.UserCacheDir()
			if err != nil {
				return fmt.Errorf("helm.gitops_repo_dir is empty and user cache dir is unavailable: %w", err)
			}
			c.Helm.GitOpsRepoDir = filepath.Join(cacheDir, "endministator", "gitops")
		}
		c.Helm.GitOpsRepoDir = filepath.Clean(expandHome(c.Helm.GitOpsRepoDir))
	}
	for i, ov := range c.Helm.SeverityOverrides {
		switch strings.ToLower(strings.TrimSpace(ov.Severity)) {
		case "critical", "warning", "info":
		default:
			return fmt.Errorf("helm.severity_overrides[%d]: severity must be critical, warning or info, got %q", i, ov.Severity)
		}
		if ov.HoldFor.Duration < 0 {
			return fmt.Errorf("helm.severity_overrides[%d]: hold_for must not be negative", i)
		}
	}
	if strings.TrimSpace(c.Grafana.URL) == "" && strings.TrimSpace(c.Direct.VictoriaMetricsURL) == "" {
		return fmt.Errorf("either grafana.url or direct.victoriametrics_url must be configured")
	}
	c.Grafana.URL = strings.TrimRight(strings.TrimSpace(c.Grafana.URL), "/")
	c.Direct.VictoriaMetricsURL = strings.TrimRight(strings.TrimSpace(c.Direct.VictoriaMetricsURL), "/")
	c.Direct.LokiURL = strings.TrimRight(strings.TrimSpace(c.Direct.LokiURL), "/")
	c.Direct.TempoURL = strings.TrimRight(strings.TrimSpace(c.Direct.TempoURL), "/")
	c.Direct.PyroscopeURL = strings.TrimRight(strings.TrimSpace(c.Direct.PyroscopeURL), "/")

	if c.Grafana.Timeout.Duration <= 0 {
		c.Grafana.Timeout = Duration{20 * time.Second}
	}
	if c.Agent.Interval.Duration <= 0 {
		c.Agent.Interval = Duration{2 * time.Minute}
	}
	if len(c.Agent.Clusters) == 0 {
		c.Agent.Clusters = []string{"production"}
	}
	if c.Connections.BaselineWindow.Duration <= 0 {
		c.Connections.BaselineWindow = Duration{time.Hour}
	}
	if c.Connections.CurrentWindow.Duration <= 0 {
		c.Connections.CurrentWindow = Duration{10 * time.Minute}
	}
	if c.Connections.Step.Duration <= 0 {
		c.Connections.Step = Duration{5 * time.Minute}
	}
	if c.Connections.MaxBaselinePoints <= 0 {
		c.Connections.MaxBaselinePoints = 60
	}
	if c.Connections.MaxBaselinePoints < 12 {
		c.Connections.MaxBaselinePoints = 12
	}
	if c.Connections.QueryBackoff.Duration < 0 {
		return fmt.Errorf("connections.query_backoff must not be negative")
	}
	if c.Connections.LivenessWindow.Duration <= 0 {
		c.Connections.LivenessWindow = Duration{2 * time.Minute}
	}
	if c.OpenRouter.Model == "" {
		c.OpenRouter.Model = "openrouter/free"
	}
	if c.OpenRouter.BaseURL == "" {
		c.OpenRouter.BaseURL = "https://openrouter.ai/api/v1"
	}
	c.OpenRouter.BaseURL = strings.TrimRight(strings.TrimSpace(c.OpenRouter.BaseURL), "/")
	c.OpenRouter.HTTPReferer = strings.TrimSpace(c.OpenRouter.HTTPReferer)
	if c.OpenRouter.HTTPReferer == "" {
		c.OpenRouter.HTTPReferer = "https://github.com/FireAnomaly/deploy-watcher"
	}
	for i := range c.Degradation.NodeDiskIgnore {
		c.Degradation.NodeDiskIgnore[i].Instance = strings.TrimSpace(c.Degradation.NodeDiskIgnore[i].Instance)
		c.Degradation.NodeDiskIgnore[i].MountpointRegex = strings.TrimSpace(c.Degradation.NodeDiskIgnore[i].MountpointRegex)
		rule := c.Degradation.NodeDiskIgnore[i]
		if rule.Instance == "" && rule.MountpointRegex == "" {
			return fmt.Errorf("degradation.node_disk_ignore[%d]: instance or mountpoint_regex must be set", i)
		}
		if rule.MountpointRegex != "" {
			if _, err := regexp.Compile(rule.MountpointRegex); err != nil {
				return fmt.Errorf("degradation.node_disk_ignore[%d]: invalid mountpoint_regex %q: %w", i, rule.MountpointRegex, err)
			}
		}
	}
	if len(c.Connections.KafkaBrokerHosts) > 0 {
		normalized := make(map[string]string, len(c.Connections.KafkaBrokerHosts))
		for k, v := range c.Connections.KafkaBrokerHosts {
			ck := strings.TrimSpace(k)
			cv := strings.TrimSpace(v)
			if ck != "" && cv != "" {
				normalized[ck] = cv
			}
		}
		c.Connections.KafkaBrokerHosts = normalized
	}
	if c.OpenRouter.Timeout.Duration <= 0 {
		c.OpenRouter.Timeout = Duration{60 * time.Second}
	}
	if c.OpenRouter.MaxTokens <= 0 {
		c.OpenRouter.MaxTokens = 4096
	}
	if c.Telegram.APIURL == "" {
		c.Telegram.APIURL = "https://api.telegram.org"
	}
	c.Telegram.APIURL = strings.TrimRight(strings.TrimSpace(c.Telegram.APIURL), "/")
	c.Telegram.TGProxyURL = strings.TrimRight(strings.TrimSpace(c.Telegram.TGProxyURL), "/")
	if c.Telegram.PollTimeout.Duration <= 0 {
		c.Telegram.PollTimeout = Duration{25 * time.Second}
	}
	if c.Digest.Interval.Duration <= 0 {
		c.Digest.Interval = Duration{time.Hour}
	}
	if c.Digest.Lookback.Duration <= 0 {
		c.Digest.Lookback = Duration{time.Hour}
	}
	c.Digest.Clusters = normalizeDigestClusters(c.Digest.Clusters)
	if len(c.Digest.Clusters) == 0 {
		c.Digest.Clusters = normalizeDigestClusters(c.Agent.Clusters)
	}
	if len(c.Digest.Clusters) == 0 {
		c.Digest.Clusters = []string{"production"}
	}
	if c.Digest.MaxGroups <= 0 {
		c.Digest.MaxGroups = 20
	}
	if c.Digest.MaxGroups > 50 {
		c.Digest.MaxGroups = 50
	}
	c.Digest.ThreadID = strings.TrimSpace(c.Digest.ThreadID)
	if c.Digest.SampleGroups < 0 || c.Digest.SamplesPerGroup < 0 {
		return fmt.Errorf("digest.sample_groups and digest.samples_per_group must not be negative")
	}
	if c.Digest.SampleGroups == 0 {
		c.Digest.SampleGroups = 5
	}
	if c.Digest.SampleGroups > 20 {
		c.Digest.SampleGroups = 20
	}
	if c.Digest.SamplesPerGroup == 0 {
		c.Digest.SamplesPerGroup = 2
	}
	if c.Digest.SamplesPerGroup > 10 {
		c.Digest.SamplesPerGroup = 10
	}
	if c.Digest.Enabled && (strings.TrimSpace(c.Telegram.BotToken) == "" || strings.TrimSpace(c.Telegram.ChatID) == "") {
		return fmt.Errorf("digest.enabled requires telegram.bot_token and telegram.chat_id")
	}
	c.Deployments.ThreadID = strings.TrimSpace(c.Deployments.ThreadID)
	c.Deployments.StateFile = strings.TrimSpace(c.Deployments.StateFile)
	if c.Deployments.Interval.Duration <= 0 {
		c.Deployments.Interval = Duration{2 * time.Minute}
	}
	if c.Deployments.MaxItems <= 0 {
		c.Deployments.MaxItems = 20
	}
	if c.Deployments.MaxItems > 50 {
		c.Deployments.MaxItems = 50
	}
	if c.Deployments.StateFile == "" {
		base := strings.TrimSpace(c.Agent.StateFile)
		if base == "" {
			base = ".endministator-state.json"
		}
		c.Deployments.StateFile = base + ".deployments.json"
	}
	c.Deployments.StateFile = filepath.Clean(expandHome(c.Deployments.StateFile))
	if c.Deployments.Enabled && (strings.TrimSpace(c.Telegram.BotToken) == "" || strings.TrimSpace(c.Telegram.ChatID) == "") {
		return fmt.Errorf("deployments.enabled requires telegram.bot_token and telegram.chat_id")
	}
	if err := c.validateModesAndReleases(); err != nil {
		return err
	}
	return c.Applications.validate()
}

func (c *Config) validateModesAndReleases() error {
	c.Helm.Mode = normalizeMode(c.Helm.Mode)
	if !validMode(c.Helm.Mode, ModeRealtime, ModeDigest, ModeOff) {
		return fmt.Errorf("helm.mode must be realtime, digest, or off, got %q", c.Helm.Mode)
	}
	c.Helm.UpstreamMode = normalizeMode(c.Helm.UpstreamMode)
	if !validMode(c.Helm.UpstreamMode, ModeRealtime, ModeDigest, ModeWeekly, ModeOff) {
		return fmt.Errorf("helm.upstream_mode must be realtime, digest, weekly, or off, got %q", c.Helm.UpstreamMode)
	}
	if c.Helm.UpstreamDigestInterval.Duration <= 0 {
		c.Helm.UpstreamDigestInterval = Duration{168 * time.Hour}
	}
	c.Helm.UpstreamDigestThreadID = strings.TrimSpace(c.Helm.UpstreamDigestThreadID)
	c.Helm.DriftMode = normalizeMode(c.Helm.DriftMode)
	if !validMode(c.Helm.DriftMode, ModeRealtime, ModeDigest, ModeOff) {
		return fmt.Errorf("helm.drift_mode must be realtime, digest, or off, got %q", c.Helm.DriftMode)
	}

	c.Degradation.Mode = normalizeMode(c.Degradation.Mode)
	if !validMode(c.Degradation.Mode, ModeRealtime, ModeDigest, ModeOff) {
		return fmt.Errorf("degradation.mode must be realtime, digest, or off, got %q", c.Degradation.Mode)
	}
	c.Degradation.DefaultRuleMode = normalizeMode(c.Degradation.DefaultRuleMode)
	if !validMode(c.Degradation.DefaultRuleMode, ModeRealtime, ModeDigest, ModeOff) {
		return fmt.Errorf("degradation.default_rule_mode must be realtime, digest, or off, got %q", c.Degradation.DefaultRuleMode)
	}
	for stage, mode := range c.Degradation.RuleModes {
		nm := normalizeMode(mode)
		if !validMode(nm, ModeRealtime, ModeDigest, ModeOff) {
			return fmt.Errorf("degradation.rule_modes[%q] must be realtime, digest, or off, got %q", stage, mode)
		}
		c.Degradation.RuleModes[stage] = nm
	}

	c.Connections.Mode = normalizeMode(c.Connections.Mode)
	if !validMode(c.Connections.Mode, ModeRealtime, ModeDigest, ModeEnrichment, ModeOff) {
		return fmt.Errorf("connections.mode must be realtime, digest, enrichment, or off, got %q", c.Connections.Mode)
	}

	c.Applications.Mode = normalizeMode(c.Applications.Mode)
	if !validMode(c.Applications.Mode, ModeRealtime, ModeDigest, ModeOff) {
		return fmt.Errorf("applications.mode must be realtime, digest, or off, got %q", c.Applications.Mode)
	}

	r := &c.Releases
	r.DefaultAppsNamespace = strings.TrimSpace(r.DefaultAppsNamespace)
	if r.DefaultAppsNamespace == "" {
		r.DefaultAppsNamespace = "default"
	}
	r.ThreadID = strings.TrimSpace(r.ThreadID)
	r.StateFile = strings.TrimSpace(r.StateFile)
	r.Clusters = normalizeDigestClusters(r.Clusters)
	if len(r.Clusters) == 0 {
		r.Clusters = normalizeDigestClusters(c.Agent.Clusters)
	}
	if len(r.Clusters) == 0 {
		r.Clusters = []string{"production"}
	}
	if r.StateFile == "" {
		base := strings.TrimSpace(c.Agent.StateFile)
		if base == "" {
			base = ".endministator-state.json"
		}
		r.StateFile = base + ".releases.json"
	}
	r.StateFile = filepath.Clean(expandHome(r.StateFile))
	if r.ApplyTimeout.Duration < 0 || r.FastCheckAt.Duration < 0 || r.FullCheckAt.Duration < 0 ||
		r.BaselineStart.Duration < 0 || r.BaselineEnd.Duration < 0 || r.PostStart.Duration < 0 ||
		r.LogHistoryRetention.Duration < 0 {
		return fmt.Errorf("releases durations must not be negative")
	}
	if r.ApplyTimeout.Duration == 0 {
		r.ApplyTimeout = Duration{5 * time.Minute}
	}
	if r.FastCheckAt.Duration == 0 {
		r.FastCheckAt = Duration{5 * time.Minute}
	}
	if r.FullCheckAt.Duration == 0 {
		r.FullCheckAt = Duration{20 * time.Minute}
	}
	if r.BaselineStart.Duration == 0 {
		r.BaselineStart = Duration{35 * time.Minute}
	}
	if r.BaselineEnd.Duration == 0 {
		r.BaselineEnd = Duration{5 * time.Minute}
	}
	if r.PostStart.Duration == 0 {
		r.PostStart = Duration{2 * time.Minute}
	}
	if r.LogHistoryRetention.Duration == 0 {
		r.LogHistoryRetention = Duration{168 * time.Hour}
	}
	if r.LogMaxEntries <= 0 {
		r.LogMaxEntries = 1000
	}
	if r.LogSpikeRatio <= 0 {
		r.LogSpikeRatio = 3.0
	}
	if r.LogSpikeMinCount <= 0 {
		r.LogSpikeMinCount = 5
	}
	if r.Enabled && c.Helm.GitOpsRepoURL == "" && c.Helm.GitOpsRepoPath == "" {
		return fmt.Errorf("releases.enabled requires helm.gitops_repo_url or helm.gitops_repo_path")
	}
	return nil
}
