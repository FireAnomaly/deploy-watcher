package config

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestLoadConfigAndEnvExpansion(t *testing.T) {
	t.Setenv("GRAFANA_TOKEN", "glsa_test_token")
	t.Setenv("OCI_REGISTRY_USER", "token")
	t.Setenv("OCI_REGISTRY_PASSWORD", "secret123")

	tmp := t.TempDir()
	cfgPath := filepath.Join(tmp, "cfg.yaml")
	content := `
grafana:
  url: "https://grafana.example.com/"
  token: "${GRAFANA_TOKEN}"
  timeout: "15s"
agent:
  clusters: ["production"]
  interval: "1m"
helm:
  enabled: true
  repositories:
    - name: app-charts
      type: oci
      url: oci://registry.example.com/registry
      username: "${OCI_REGISTRY_USER}"
      password: "${OCI_REGISTRY_PASSWORD}"
`
	if err := os.WriteFile(cfgPath, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := Load(cfgPath)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.Grafana.URL != "https://grafana.example.com" {
		t.Fatalf("URL not trimmed: %q", cfg.Grafana.URL)
	}
	if cfg.Grafana.Token != "glsa_test_token" {
		t.Fatalf("Token = %q, want glsa_test_token", cfg.Grafana.Token)
	}
	if cfg.Grafana.Timeout.Duration != 15*time.Second {
		t.Fatalf("Timeout = %v, want 15s", cfg.Grafana.Timeout.Duration)
	}
	if len(cfg.Helm.Repositories) != 1 || cfg.Helm.Repositories[0].Password != "secret123" {
		t.Fatalf("unexpected repositories: %+v", cfg.Helm.Repositories)
	}
}

func TestOpenRouterActivationAndEvidencePrivacyRequireOptIn(t *testing.T) {
	t.Setenv("OPENROUTER_API_KEY", "sk-env-secret")
	for _, tt := range []struct {
		name    string
		yaml    string
		enabled bool
		samples bool
		key     string
	}{
		{name: "default", yaml: "{}", key: "sk-env-secret"},
		{name: "disabled with env key", yaml: "openrouter:\n  enabled: false\n", key: "sk-env-secret"},
		{name: "disabled with explicit key", yaml: "openrouter:\n  enabled: false\n  api_key: sk-file\n", key: "sk-file"},
		{name: "explicit enabled", yaml: "openrouter:\n  enabled: true\n", enabled: true, key: "sk-env-secret"},
		{name: "samples opt in", yaml: "openrouter:\n  enabled: true\n  include_evidence_samples: true\n", enabled: true, samples: true, key: "sk-env-secret"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "config.yaml")
			if err := os.WriteFile(path, []byte(tt.yaml), 0o600); err != nil {
				t.Fatal(err)
			}
			cfg, err := Load(path)
			if err != nil {
				t.Fatal(err)
			}
			if cfg.OpenRouter.Enabled != tt.enabled || cfg.OpenRouter.IncludeEvidenceSamples != tt.samples || cfg.OpenRouter.APIKey != tt.key {
				t.Fatalf("activation/privacy precedence wrong: enabled=%v samples=%v key matches=%v",
					cfg.OpenRouter.Enabled, cfg.OpenRouter.IncludeEvidenceSamples, cfg.OpenRouter.APIKey == tt.key)
			}
		})
	}
	cfg, err := Load("")
	if err != nil || cfg.OpenRouter.Enabled || cfg.OpenRouter.IncludeEvidenceSamples {
		t.Fatalf("env key must not opt in: enabled=%v samples=%v err=%v", cfg.OpenRouter.Enabled, cfg.OpenRouter.IncludeEvidenceSamples, err)
	}
}

func TestManagedGitOpsRepoConfig(t *testing.T) {
	cacheDir := t.TempDir()
	homeDir := t.TempDir()
	t.Setenv("XDG_CACHE_HOME", cacheDir)
	t.Setenv("HOME", homeDir)

	write := func(content string) string {
		t.Helper()
		path := filepath.Join(t.TempDir(), "config.yaml")
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}

	cfg, err := Load(write(`
grafana:
  url: "https://mon.example"
helm:
  gitops_repo_url: "ssh://git@example.invalid/infra/gitops.git"
  gitops_repo_ref: "v1.35"
`))
	if err != nil {
		t.Fatalf("Load managed repo: %v", err)
	}
	wantCache := filepath.Join(cacheDir, "endministator", "gitops")
	if cfg.Helm.GitOpsRepoDir != wantCache {
		t.Fatalf("default dir = %q, want %q", cfg.Helm.GitOpsRepoDir, wantCache)
	}
	if cfg.Helm.GitOpsRepoRef != "v1.35" {
		t.Fatalf("ref = %q", cfg.Helm.GitOpsRepoRef)
	}

	cfg, err = Load(write(`
grafana:
  url: "https://mon.example"
helm:
  gitops_repo_url: "ssh://git@example.invalid/infra/gitops.git"
  gitops_repo_dir: "~/gitops-cache"
`))
	if err != nil {
		t.Fatalf("Load expanded dir: %v", err)
	}
	if want := filepath.Join(homeDir, "gitops-cache"); cfg.Helm.GitOpsRepoDir != want {
		t.Fatalf("expanded dir = %q, want %q", cfg.Helm.GitOpsRepoDir, want)
	}

	if _, err := Load(write(`
grafana:
  url: "https://mon.example"
helm:
  gitops_repo_path: "/tmp/manual-checkout"
  gitops_repo_url: "ssh://git@example.invalid/infra/gitops.git"
`)); err == nil {
		t.Fatal("expected mutually exclusive checkout settings to fail validation")
	}
}

func TestDeliveryModesAndReleasesValidation(t *testing.T) {
	write := func(content string) string {
		t.Helper()
		path := filepath.Join(t.TempDir(), "config.yaml")
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}

	cfg, err := Load(write(`
grafana:
  url: "https://mon.example"
helm:
  gitops_repo_path: "/tmp/gotk"
  upstream_mode: "weekly"
  drift_mode: "digest"
degradation:
  mode: "realtime"
  default_rule_mode: "digest"
  rule_modes:
    node_not_ready: "realtime"
    cpu_throttling: "off"
connections:
  mode: "enrichment"
applications:
  enabled: false
  mode: "realtime"
  alert_on_known_steady: false
releases:
  enabled: true
  notify_on_ok: true
`))
	if err != nil {
		t.Fatalf("Load valid modes & releases: %v", err)
	}
	if cfg.Degradation.RuleMode("node_not_ready") != ModeRealtime {
		t.Fatalf("node_not_ready mode = %q", cfg.Degradation.RuleMode("node_not_ready"))
	}
	if cfg.Degradation.RuleMode("cpu_throttling") != ModeOff {
		t.Fatalf("cpu_throttling mode = %q", cfg.Degradation.RuleMode("cpu_throttling"))
	}
	if cfg.Degradation.RuleMode("pvc_usage_high") != ModeDigest {
		t.Fatalf("pvc_usage_high fallback mode = %q", cfg.Degradation.RuleMode("pvc_usage_high"))
	}
	if cfg.Connections.EffectiveMode() != ModeEnrichment {
		t.Fatalf("connections mode = %q", cfg.Connections.EffectiveMode())
	}
	if cfg.Helm.EffectiveUpstreamMode() != ModeWeekly {
		t.Fatalf("helm upstream_mode = %q", cfg.Helm.EffectiveUpstreamMode())
	}
	if cfg.Applications.ShouldAlertOnKnownSteady() {
		t.Fatal("expected alert_on_known_steady=false")
	}

	if _, err := Load(write(`
grafana:
  url: "https://mon.example"
connections:
  mode: "weekly"
`)); err == nil {
		t.Fatal("expected invalid connections.mode to fail")
	}

	if _, err := Load(write(`
grafana:
  url: "https://mon.example"
releases:
  enabled: true
`)); err == nil {
		t.Fatal("expected releases.enabled without gitops repo to fail")
	}
}

func TestConfigurableInfraParametersValidationAndDefaults(t *testing.T) {
	write := func(content string) string {
		t.Helper()
		path := filepath.Join(t.TempDir(), "config.yaml")
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}

	def := Default()
	if def.Releases.DefaultAppsNamespace != "default" {
		t.Fatalf("default apps namespace = %q, want default", def.Releases.DefaultAppsNamespace)
	}
	if def.OpenRouter.HTTPReferer != "https://github.com/FireAnomaly/deploy-watcher" {
		t.Fatalf("default http_referer = %q", def.OpenRouter.HTTPReferer)
	}

	cfg, err := Load(write(`
degradation:
  node_disk_ignore:
    - instance: " node-1 "
      mountpoint_regex: " /|/home "
connections:
  kafka_broker_hosts:
    " production ": " broker-1 "
    "empty": "   "
releases:
  default_apps_namespace: " my-apps "
openrouter:
  http_referer: " https://example.org/monitor "
`))
	if err != nil {
		t.Fatalf("Load valid infra overrides: %v", err)
	}
	if len(cfg.Degradation.NodeDiskIgnore) != 1 || cfg.Degradation.NodeDiskIgnore[0].Instance != "node-1" || cfg.Degradation.NodeDiskIgnore[0].MountpointRegex != "/|/home" {
		t.Fatalf("unexpected node_disk_ignore: %+v", cfg.Degradation.NodeDiskIgnore)
	}
	if len(cfg.Connections.KafkaBrokerHosts) != 1 || cfg.Connections.KafkaBrokerHosts["production"] != "broker-1" {
		t.Fatalf("unexpected kafka_broker_hosts: %+v", cfg.Connections.KafkaBrokerHosts)
	}
	if cfg.Releases.DefaultAppsNamespace != "my-apps" {
		t.Fatalf("default_apps_namespace = %q, want my-apps", cfg.Releases.DefaultAppsNamespace)
	}
	if cfg.OpenRouter.HTTPReferer != "https://example.org/monitor" {
		t.Fatalf("http_referer = %q", cfg.OpenRouter.HTTPReferer)
	}

	if _, err := Load(write(`
degradation:
  node_disk_ignore:
    - instance: "  "
      mountpoint_regex: ""
`)); err == nil {
		t.Fatal("expected empty node_disk_ignore rule to fail")
	}

	if _, err := Load(write(`
degradation:
  node_disk_ignore:
    - mountpoint_regex: "[invalid"
`)); err == nil {
		t.Fatal("expected invalid node_disk_ignore regex to fail")
	}
}

func TestExampleConfigLoads(t *testing.T) {
	for _, k := range []string{
		"GRAFANA_URL", "GRAFANA_TOKEN", "VICTORIAMETRICS_URL", "LOKI_URL", "TEMPO_URL", "PYROSCOPE_URL",
		"OPENROUTER_API_KEY", "OPENROUTER_BASE_URL", "OPENROUTER_MODEL",
		"TELEGRAM_BOT_TOKEN", "TELEGRAM_API_URL", "TELEGRAM_CHAT_ID", "TELEGRAM_THREAD_ID", "TGPROXY_URL",
		"OCI_REGISTRY_USER", "OCI_REGISTRY_PASSWORD", "ENDMINISTATOR_WEBHOOK_URL",
	} {
		t.Setenv(k, "")
	}
	cfg, err := Load(filepath.Join("..", "..", "config.example.yaml"))
	if err != nil {
		t.Fatalf("config.example.yaml failed to load: %v", err)
	}
	if cfg.Grafana.URL != "https://grafana.example.com" {
		t.Fatalf("unexpected grafana.url: %q", cfg.Grafana.URL)
	}
	if cfg.Releases.DefaultAppsNamespace != "default" {
		t.Fatalf("unexpected releases.default_apps_namespace: %q", cfg.Releases.DefaultAppsNamespace)
	}
	if cfg.OpenRouter.HTTPReferer != "https://github.com/FireAnomaly/deploy-watcher" {
		t.Fatalf("unexpected openrouter.http_referer: %q", cfg.OpenRouter.HTTPReferer)
	}
}
