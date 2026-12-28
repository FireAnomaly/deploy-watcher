package releases

import (
	"context"
	"fmt"
	"log"
	"strings"
	"sync"
	"time"

	"github.com/FireAnomaly/deploy-watcher/internal/clients"
	"github.com/FireAnomaly/deploy-watcher/internal/config"
	"github.com/FireAnomaly/deploy-watcher/internal/detect"
)

type StepResult struct {
	Detected  int
	Applied   int
	Reported  int
	Alerts    int
	Errors    []string
	ActiveCnt int
}

type Tracker struct {
	cfg       config.Config
	arsenal   detect.Arsenal
	statePath string
	mu        sync.Mutex
}

func NewTracker(cfg config.Config, arsenal detect.Arsenal) *Tracker {
	return &Tracker{
		cfg:       cfg,
		arsenal:   arsenal,
		statePath: cfg.Releases.StateFile,
	}
}

func (t *Tracker) Status() (PersistedState, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	return loadState(t.statePath)
}

func (t *Tracker) Step(ctx context.Context, now time.Time) (StepResult, error) {
	if now.IsZero() {
		now = time.Now().UTC()
	}
	t.mu.Lock()
	defer t.mu.Unlock()

	var res StepResult
	if !t.cfg.Releases.Enabled {
		return res, nil
	}

	st, err := loadState(t.statePath)
	if err != nil {
		return res, err
	}

	repoDir, headSHA, newCommits, err := t.syncAndReadCommits(ctx, st.LastSeenSHA)
	if err != nil {
		res.Errors = append(res.Errors, err.Error())
	} else if st.LastSeenSHA == "" {
		// First run: seed HEAD without replaying historical commits.
		st.LastSeenSHA = headSHA
	} else if len(newCommits) > 0 {
		for _, c := range newCommits {
			extracted := ExtractCommitReleases(ctx, repoDir, c, t.cfg.Releases.Clusters, t.cfg.Releases.DefaultAppsNamespace, 30*time.Second)
			for _, rel := range extracted {
				rel.State = StateApplying
				rel.DetectedAt = now
				t.supersedeOverlapping(&st, rel, now)
				st.Releases = append(st.Releases, rel)
				res.Detected++
			}
		}
		st.LastSeenSHA = headSHA
	}

	// Advance APPLYING releases
	gotkByCluster := map[string][]clients.VectorSample{}
	for _, rel := range st.Releases {
		if rel.State != StateApplying {
			continue
		}
		gotkSamples, ok := gotkByCluster[rel.Cluster]
		if !ok && t.arsenal.Prometheus != nil {
			s, qErr := t.arsenal.Prometheus.QueryInstant(ctx, fmt.Sprintf(`gotk_resource_info{cluster=%q}`, rel.Cluster), now)
			if qErr != nil {
				res.Errors = append(res.Errors, fmt.Sprintf("gotk_resource_info(%s): %v", rel.Cluster, qErr))
				continue
			}
			gotkSamples = s
			gotkByCluster[rel.Cluster] = s
		}

		applied, failedMsg := t.checkApplied(ctx, repoDir, rel, gotkSamples, now)
		if applied {
			rel.State = StateWatching
			rel.AppliedAt = now
			res.Applied++
			continue
		}
		if now.Sub(rel.DetectedAt) >= t.cfg.Releases.ApplyTimeout.Duration {
			if !rel.ApplyAlertSent {
				isTimeout := failedMsg == ""
				lokiSamples := t.fetchFluxErrors(ctx, rel.Cluster, rel.Services, now)
				card := RenderApplyFailureCard(rel, failedMsg, lokiSamples, isTimeout)
				t.sendCard(ctx, card)
				rel.ApplyAlertSent = true
				res.Alerts++
			}
			if now.Sub(rel.DetectedAt) >= t.cfg.Releases.ApplyTimeout.Duration*3 {
				rel.State = StateReported
				rel.ReportedAt = now
				rel.Outcome = "apply_failed"
				res.Reported++
			}
		}
	}

	// Advance WATCHING releases
	for _, rel := range st.Releases {
		if rel.State != StateWatching {
			continue
		}
		if !rel.FastCheckDone && now.Sub(rel.AppliedAt) >= t.cfg.Releases.FastCheckAt.Duration {
			fastRep := EvaluateFastCheck(ctx, t.cfg, t.arsenal, st.KnownLogFamilies, rel, now)
			rel.FastCheckDone = true
			if fastRep.HasProblems && !rel.FastAlertSent {
				t.sendCard(ctx, RenderFastCheckCard(rel, fastRep))
				rel.FastAlertSent = true
				res.Alerts++
			}
		}
		if now.Sub(rel.AppliedAt) >= t.cfg.Releases.FullCheckAt.Duration {
			fullRep := EvaluatePostPushDiff(ctx, t.cfg, t.arsenal, st.KnownLogFamilies, rel, now)
			if fullRep.HasProblems || t.cfg.Releases.NotifyOnOK {
				t.sendCard(ctx, RenderFinalCard(rel, fullRep))
				res.Alerts++
			}
			rel.State = StateReported
			rel.ReportedAt = now
			if fullRep.HasProblems {
				rel.Outcome = "regressed"
			} else {
				rel.Outcome = "ok"
			}
			res.Reported++
		}
	}

	for _, rel := range st.Releases {
		if rel.State == StateApplying || rel.State == StateWatching {
			res.ActiveCnt++
		}
	}

	pruneState(&st, now, t.cfg.Releases.LogHistoryRetention.Duration)
	if err := saveState(t.statePath, st); err != nil {
		return res, err
	}
	return res, nil
}

func (t *Tracker) syncAndReadCommits(ctx context.Context, lastSeenSHA string) (string, string, []clients.GitCommit, error) {
	unlock := clients.LockGitOpsRepo()
	defer unlock()

	repoDir := t.cfg.Helm.GitOpsRepoPath
	if t.cfg.Helm.GitOpsRepoURL != "" {
		if err := clients.SyncGitOpsRepoLocked(ctx, t.cfg.Helm.GitOpsRepoURL, t.cfg.Helm.GitOpsRepoDir, t.cfg.Helm.GitOpsRepoRef, 60*time.Second); err != nil {
			return "", "", nil, fmt.Errorf("sync gitops repo: %w", err)
		}
		repoDir = t.cfg.Helm.GitOpsRepoDir
	}
	if repoDir == "" {
		return "", "", nil, fmt.Errorf("gitops repo path is empty")
	}
	headSHA, err := clients.GitHeadSHA(ctx, repoDir, 30*time.Second)
	if err != nil {
		return "", "", nil, fmt.Errorf("git head: %w", err)
	}
	if lastSeenSHA == "" || lastSeenSHA == headSHA {
		return repoDir, headSHA, nil, nil
	}
	commits, err := clients.GitCommitsBetween(ctx, repoDir, lastSeenSHA, headSHA, 30*time.Second)
	if err != nil {
		return "", "", nil, fmt.Errorf("git log %s..%s: %w", lastSeenSHA, headSHA, err)
	}
	return repoDir, headSHA, commits, nil
}

func (t *Tracker) supersedeOverlapping(st *PersistedState, incoming *TrackedRelease, now time.Time) {
	incomingSvcs := map[string]bool{}
	for _, s := range incoming.Services {
		incomingSvcs[s.Namespace+"/"+s.Name] = true
	}
	for _, existing := range st.Releases {
		if existing.Cluster != incoming.Cluster || (existing.State != StateApplying && existing.State != StateWatching) {
			continue
		}
		for _, s := range existing.Services {
			if incomingSvcs[s.Namespace+"/"+s.Name] {
				existing.State = StateReported
				existing.ReportedAt = now
				existing.SupersededBy = incoming.ShortSHA
				existing.Outcome = "superseded"
				break
			}
		}
	}
}

func (t *Tracker) checkApplied(ctx context.Context, repoDir string, rel *TrackedRelease, gotkSamples []clients.VectorSample, now time.Time) (bool, string) {
	if t.arsenal.Prometheus == nil {
		return false, ""
	}
	if repoDir == "" {
		if t.cfg.Helm.GitOpsRepoURL != "" {
			repoDir = t.cfg.Helm.GitOpsRepoDir
		} else {
			repoDir = t.cfg.Helm.GitOpsRepoPath
		}
	}
	for _, svc := range rel.Services {
		kustOK := false
		hrOK := svc.Kind != "HelmRelease"
		for _, s := range gotkSamples {
			m := s.Metric
			kind := m["customresource_kind"]
			name := m["name"]
			ready := m["ready"]
			if kind == "Kustomization" && name == svc.Kustomization {
				if ready == "False" {
					return false, fmt.Sprintf("Kustomization/%s ready=False", name)
				}
				if ready == "True" && kustomizationCoversCommit(ctx, repoDir, m["revision"], rel) {
					kustOK = true
				}
			}
			if kind == "HelmRelease" && name == svc.Name {
				if ready == "False" {
					return false, fmt.Sprintf("HelmRelease/%s ready=False", name)
				}
				if ready == "True" {
					tagMatch := svc.NewImageTag == "" || m["image_tag"] == "" || m["image_tag"] == svc.NewImageTag
					if tagMatch {
						hrOK = true
					}
				}
			}
		}
		if !kustOK || !hrOK {
			return false, ""
		}

		// Verify Kubernetes Deployment rollout is complete
		availQ := fmt.Sprintf(`(max(kube_deployment_status_replicas_available{cluster=%q,namespace=%q,deployment=%q}) == max(kube_deployment_spec_replicas{cluster=%q,namespace=%q,deployment=%q}))`,
			rel.Cluster, svc.Namespace, svc.Name, rel.Cluster, svc.Namespace, svc.Name)
		if samples, err := t.arsenal.Prometheus.QueryInstant(ctx, availQ, now); err != nil || len(samples) == 0 || samples[0].Value < 1 {
			return false, ""
		}
	}
	return true, ""
}

func kustomizationCoversCommit(ctx context.Context, repoDir, revision string, rel *TrackedRelease) bool {
	if rel == nil {
		return false
	}
	if (rel.CommitSHA != "" && strings.Contains(revision, rel.CommitSHA)) ||
		(rel.ShortSHA != "" && strings.Contains(revision, rel.ShortSHA)) {
		return true
	}
	revSHA := extractRevisionSHA(revision)
	if repoDir == "" || revSHA == "" || rel.CommitSHA == "" {
		return false
	}
	return clients.GitIsAncestor(ctx, repoDir, rel.CommitSHA, revSHA, 10*time.Second)
}

func extractRevisionSHA(revision string) string {
	revision = strings.TrimSpace(revision)
	if revision == "" {
		return ""
	}
	if idx := strings.LastIndex(revision, ":"); idx >= 0 && idx+1 < len(revision) {
		return strings.TrimSpace(revision[idx+1:])
	}
	return revision
}

func (t *Tracker) fetchFluxErrors(ctx context.Context, cluster string, svcs []TrackedService, now time.Time) []string {
	if t.arsenal.Loki == nil {
		return nil
	}
	logql := fmt.Sprintf(`{cluster=%q, namespace="flux-system", level="error"}`, cluster)
	entries, err := t.arsenal.Loki.QueryLogs(ctx, logql, now.Add(-15*time.Minute), now, 50)
	if err != nil {
		return nil
	}
	var out []string
	for _, e := range entries {
		for _, s := range svcs {
			if strings.Contains(e.Line, s.Name) {
				out = append(out, e.Line)
				break
			}
		}
		if len(out) >= 3 {
			break
		}
	}
	return out
}

func (t *Tracker) sendCard(ctx context.Context, htmlText string) {
	if t.arsenal.Telegram == nil || !t.arsenal.Telegram.ConfiguredForPush(t.cfg.Telegram.ChatID) {
		log.Printf("releases: %s", htmlText)
		return
	}
	threadID := strings.TrimSpace(t.cfg.Releases.ThreadID)
	if threadID == "" {
		threadID = t.cfg.Telegram.ThreadID
	}
	rich := strings.ReplaceAll(htmlText, "\n", "<br>")
	if err := t.arsenal.Telegram.SendAlert(ctx, t.cfg.Telegram.ChatID, threadID, rich, htmlText, nil); err != nil {
		log.Printf("releases: telegram send failed: %v", err)
	}
}
