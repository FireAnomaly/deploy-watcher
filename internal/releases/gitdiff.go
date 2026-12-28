package releases

import (
	"context"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"reflect"
	"strings"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/FireAnomaly/deploy-watcher/internal/clients"
)

type parsedManifest struct {
	Kind         string
	Name         string
	Namespace    string
	ChartVersion string
	ImageTag     string
	Values       map[string]any
}

// ExtractCommitReleases inspects changed YAML manifests in a GitOps commit and
// groups affected services by cluster into TrackedRelease records.
func ExtractCommitReleases(ctx context.Context, repoDir string, commit clients.GitCommit, allowedClusters []string, defaultAppsNS string, timeout time.Duration) []*TrackedRelease {
	trailers := parseTrailers(commit.Body)
	byCluster := map[string]*TrackedRelease{}
	var order []string

	for _, relPath := range commit.ChangedFiles {
		lower := strings.ToLower(relPath)
		ext := filepath.Ext(lower)
		if ext != ".yaml" && ext != ".yml" {
			continue
		}
		base := filepath.Base(lower)
		if base == "kustomization.yaml" || base == "kustomization.yml" ||
			strings.HasSuffix(lower, ".sops.yaml") || strings.HasSuffix(lower, ".enc.yaml") {
			continue
		}

		afterRaw, afterOK, err := clients.GitShowFile(ctx, repoDir, commit.SHA, relPath, timeout)
		if err != nil || !afterOK {
			continue
		}
		beforeRaw, beforeOK, _ := clients.GitShowFile(ctx, repoDir, commit.SHA+"^", relPath, timeout)

		afterDocs := parseManifestDocs(afterRaw)
		if len(afterDocs) == 0 {
			continue
		}
		var beforeDocs []parsedManifest
		if beforeOK {
			beforeDocs = parseManifestDocs(beforeRaw)
		}

		cluster := inferCluster(relPath, trailers["Flux-Env"], allowedClusters)
		if cluster == "" {
			continue
		}
		kust := inferKustomization(relPath)

		for _, doc := range afterDocs {
			if doc.Name == "" {
				continue
			}
			ns := doc.Namespace
			if ns == "" {
				if strings.HasPrefix(relPath, "apps/") {
					if ns = strings.TrimSpace(defaultAppsNS); ns == "" {
						ns = "default"
					}
				} else {
					ns = "default"
				}
			}
			prev, hasPrev := findMatchingDoc(beforeDocs, doc.Kind, doc.Name, ns)
			svc := TrackedService{
				Name:            doc.Name,
				Namespace:       ns,
				Kustomization:   kust,
				Kind:            doc.Kind,
				NewImageTag:     doc.ImageTag,
				NewChartVersion: doc.ChartVersion,
			}
			if hasPrev {
				svc.OldImageTag = prev.ImageTag
				svc.OldChartVersion = prev.ChartVersion
				svc.ConfigChanged = valuesChanged(prev.Values, doc.Values)
			} else {
				svc.ConfigChanged = true
			}
			svc.DiffSummary = buildDiffSummary(svc, hasPrev)

			rel, ok := byCluster[cluster]
			if !ok {
				rel = &TrackedRelease{
					ID:          fmt.Sprintf("%s-%s", commit.ShortSHA, cluster),
					CommitSHA:   commit.SHA,
					ShortSHA:    commit.ShortSHA,
					Subject:     commit.Subject,
					Author:      commit.Author,
					TriggeredBy: trailers["Triggered-By"],
					SourceURL:   trailers["Source"],
					Cluster:     cluster,
					State:       StateDetected,
					DetectedAt:  commit.CommittedAt,
				}
				byCluster[cluster] = rel
				order = append(order, cluster)
			}
			rel.Services = append(rel.Services, svc)
		}
	}

	out := make([]*TrackedRelease, 0, len(order))
	for _, cl := range order {
		out = append(out, byCluster[cl])
	}
	return out
}

func parseTrailers(body string) map[string]string {
	out := map[string]string{}
	for _, line := range strings.Split(body, "\n") {
		idx := strings.Index(line, ":")
		if idx <= 0 {
			continue
		}
		k := strings.TrimSpace(line[:idx])
		v := strings.TrimSpace(line[idx+1:])
		if k != "" && v != "" && !strings.Contains(k, " ") {
			out[k] = v
		}
	}
	return out
}

func inferCluster(relPath, fluxEnv string, allowed []string) string {
	parts := strings.Split(filepath.ToSlash(relPath), "/")
	for _, p := range parts {
		for _, cl := range allowed {
			if p == cl {
				return cl
			}
		}
	}
	if fluxEnv != "" {
		for _, cl := range allowed {
			if fluxEnv == cl {
				return cl
			}
		}
	}
	return ""
}

func inferKustomization(relPath string) string {
	p := filepath.ToSlash(relPath)
	switch {
	case strings.HasPrefix(p, "apps/"):
		return "apps"
	case strings.HasPrefix(p, "infrastructure/"):
		return "infrastructure"
	case strings.HasPrefix(p, "clusters/"):
		return "flux-system"
	default:
		return "apps"
	}
}

func parseManifestDocs(raw []byte) []parsedManifest {
	dec := yaml.NewDecoder(strings.NewReader(string(raw)))
	var out []parsedManifest
	for {
		var doc struct {
			Kind     string `yaml:"kind"`
			Metadata struct {
				Name      string `yaml:"name"`
				Namespace string `yaml:"namespace"`
			} `yaml:"metadata"`
			Spec struct {
				ReleaseName string `yaml:"releaseName"`
				Chart       struct {
					Spec struct {
						Version string `yaml:"version"`
					} `yaml:"spec"`
				} `yaml:"chart"`
				Values map[string]any `yaml:"values"`
			} `yaml:"spec"`
		}
		err := dec.Decode(&doc)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			break
		}
		switch doc.Kind {
		case "HelmRelease", "Deployment", "StatefulSet", "DaemonSet":
		default:
			continue
		}
		name := strings.TrimSpace(doc.Metadata.Name)
		if doc.Kind == "HelmRelease" && strings.TrimSpace(doc.Spec.ReleaseName) != "" {
			name = strings.TrimSpace(doc.Spec.ReleaseName)
		}
		imgTag := ""
		if img, ok := doc.Spec.Values["image"].(map[string]any); ok {
			if tag, ok := img["tag"].(string); ok {
				imgTag = strings.TrimSpace(tag)
			}
		}
		out = append(out, parsedManifest{
			Kind:         doc.Kind,
			Name:         name,
			Namespace:    strings.TrimSpace(doc.Metadata.Namespace),
			ChartVersion: strings.TrimSpace(doc.Spec.Chart.Spec.Version),
			ImageTag:     imgTag,
			Values:       doc.Spec.Values,
		})
	}
	return out
}

func findMatchingDoc(docs []parsedManifest, kind, name, ns string) (parsedManifest, bool) {
	for _, d := range docs {
		dNS := d.Namespace
		if dNS == "" {
			dNS = ns
		}
		if d.Kind == kind && d.Name == name && dNS == ns {
			return d, true
		}
	}
	return parsedManifest{}, false
}

func valuesChanged(before, after map[string]any) bool {
	b := cloneWithoutImageTag(before)
	a := cloneWithoutImageTag(after)
	return !reflect.DeepEqual(b, a)
}

func cloneWithoutImageTag(in map[string]any) map[string]any {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]any, len(in))
	for k, v := range in {
		if k == "image" {
			if img, ok := v.(map[string]any); ok {
				cp := make(map[string]any, len(img))
				for ik, iv := range img {
					if ik != "tag" {
						cp[ik] = iv
					}
				}
				if len(cp) > 0 {
					out[k] = cp
				}
				continue
			}
		}
		out[k] = v
	}
	return out
}

func buildDiffSummary(svc TrackedService, hasPrev bool) string {
	if !hasPrev {
		if svc.NewImageTag != "" {
			return fmt.Sprintf("new: %s", svc.NewImageTag)
		}
		return "new manifest"
	}
	var parts []string
	if svc.NewImageTag != "" && svc.OldImageTag != svc.NewImageTag {
		if svc.OldImageTag != "" {
			parts = append(parts, fmt.Sprintf("image: %s → %s", svc.OldImageTag, svc.NewImageTag))
		} else {
			parts = append(parts, fmt.Sprintf("image: %s", svc.NewImageTag))
		}
	}
	if svc.NewChartVersion != "" && svc.OldChartVersion != svc.NewChartVersion {
		if svc.OldChartVersion != "" {
			parts = append(parts, fmt.Sprintf("chart: %s → %s", svc.OldChartVersion, svc.NewChartVersion))
		} else {
			parts = append(parts, fmt.Sprintf("chart: %s", svc.NewChartVersion))
		}
	}
	if svc.ConfigChanged {
		parts = append(parts, "config updated")
	}
	if len(parts) == 0 {
		return "metadata updated"
	}
	return strings.Join(parts, ", ")
}
