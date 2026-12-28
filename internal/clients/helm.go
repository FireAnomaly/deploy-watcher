package clients

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/FireAnomaly/deploy-watcher/internal/semver"
)

var ErrOCIUnauthorized = errors.New("oci registry requires authentication")

type ChartVersionInfo struct {
	Version    string
	AppVersion string
	Deprecated bool
}

type HelmRepoCatalog struct {
	RepoURL string
	Charts  map[string][]ChartVersionInfo
}

type GitOpsHelmRelease struct {
	Cluster         string
	Name            string
	Namespace       string
	Chart           string
	Version         string
	SourceName      string
	SourceNamespace string
	ImageTag        string
	Suspended       bool
	FilePath        string
}

type GitOpsHelmRepo struct {
	Cluster   string
	Name      string
	Namespace string
	Type      string
	URL       string
	FilePath  string
}

type GitOpsSnapshot struct {
	Releases     []GitOpsHelmRelease
	Repositories []GitOpsHelmRepo
}

type HelmClient struct {
	http *HTTPClient
}

func NewHelmClient(timeout time.Duration) *HelmClient {
	return &HelmClient{
		http: NewHTTPClient("", "", timeout),
	}
}

func NewHelmClientWithDoer(doer Doer) *HelmClient {
	return &HelmClient{
		http: NewHTTPClientWithDoer("", "", doer),
	}
}

type helmIndexYAML struct {
	Entries map[string][]struct {
		Version    string `yaml:"version"`
		AppVersion string `yaml:"appVersion"`
		Deprecated bool   `yaml:"deprecated"`
	} `yaml:"entries"`
}

func (h *HelmClient) FetchHelmRepoCatalog(ctx context.Context, repoURL string) (HelmRepoCatalog, error) {
	base := strings.TrimRight(strings.TrimSpace(repoURL), "/")
	if base == "" {
		return HelmRepoCatalog{}, fmt.Errorf("empty helm repo URL")
	}
	indexURL := base + "/index.yaml"
	raw, status, _, err := h.http.GetBytes(ctx, indexURL, map[string]string{
		"Accept": "application/yaml, text/yaml, */*",
	})
	if err != nil {
		return HelmRepoCatalog{}, fmt.Errorf("fetch %s: %w", indexURL, err)
	}
	if status < 200 || status >= 300 {
		return HelmRepoCatalog{}, fmt.Errorf("fetch %s: HTTP %d: %s", indexURL, status, truncateSnippet(raw, 200))
	}
	var idx helmIndexYAML
	if err := yaml.Unmarshal(raw, &idx); err != nil {
		return HelmRepoCatalog{}, fmt.Errorf("decode %s: %w", indexURL, err)
	}
	charts := make(map[string][]ChartVersionInfo, len(idx.Entries))
	for name, entries := range idx.Entries {
		versions := make([]ChartVersionInfo, 0, len(entries))
		for _, e := range entries {
			if strings.TrimSpace(e.Version) == "" {
				continue
			}
			versions = append(versions, ChartVersionInfo{
				Version:    e.Version,
				AppVersion: e.AppVersion,
				Deprecated: e.Deprecated,
			})
		}
		charts[name] = versions
	}
	return HelmRepoCatalog{
		RepoURL: base,
		Charts:  charts,
	}, nil
}
func (h *HelmClient) ListOCITags(ctx context.Context, ociBaseURL, chartName, username, password string) ([]string, error) {
	trimmed := strings.TrimSpace(ociBaseURL)
	scheme := "https"
	switch {
	case strings.HasPrefix(trimmed, "oci://"):
		trimmed = strings.TrimPrefix(trimmed, "oci://")
	case strings.HasPrefix(trimmed, "http://"):
		scheme = "http"
		trimmed = strings.TrimPrefix(trimmed, "http://")
	case strings.HasPrefix(trimmed, "https://"):
		trimmed = strings.TrimPrefix(trimmed, "https://")
	}
	trimmed = strings.TrimRight(trimmed, "/")
	parts := strings.SplitN(trimmed, "/", 2)
	if len(parts) == 0 || parts[0] == "" {
		return nil, fmt.Errorf("invalid OCI URL %q", ociBaseURL)
	}
	host := parts[0]
	repoPath := strings.Trim(chartName, "/")
	if len(parts) == 2 && parts[1] != "" {
		repoPath = strings.Trim(parts[1], "/") + "/" + repoPath
	}

	nextPath := fmt.Sprintf("%s://%s/v2/%s/tags/list?n=500", scheme, host, repoPath)
	var allTags []string
	var bearerToken string

	for page := 0; page < 5 && nextPath != ""; page++ {
		hdrs := map[string]string{}
		if bearerToken != "" {
			hdrs["Authorization"] = "Bearer " + bearerToken
		}
		raw, status, respHdr, err := h.http.GetBytes(ctx, nextPath, hdrs)
		if err != nil {
			return nil, fmt.Errorf("oci tags %s: %w", nextPath, err)
		}
		if status == http.StatusUnauthorized && bearerToken == "" {
			chal := respHdr.Get("Www-Authenticate")
			tok, tokErr := h.fetchOCIBearerToken(ctx, chal, username, password)
			if tokErr != nil {
				if username == "" && password == "" && strings.Contains(tokErr.Error(), "HTTP 401") {
					return nil, fmt.Errorf("%w: %s", ErrOCIUnauthorized, nextPath)
				}
				return nil, fmt.Errorf("oci auth %s: %w", nextPath, tokErr)
			}
			bearerToken = tok
			raw, status, respHdr, err = h.http.GetBytes(ctx, nextPath, map[string]string{
				"Authorization": "Bearer " + bearerToken,
			})
			if err != nil {
				return nil, fmt.Errorf("oci tags retry %s: %w", nextPath, err)
			}
		}
		if status < 200 || status >= 300 {
			return nil, fmt.Errorf("oci tags %s: HTTP %d: %s", nextPath, status, truncateSnippet(raw, 200))
		}
		var payload struct {
			Tags []string `json:"tags"`
		}
		if err := json.Unmarshal(raw, &payload); err != nil {
			return nil, fmt.Errorf("decode oci tags: %w", err)
		}
		allTags = append(allTags, payload.Tags...)
		nextPath = parseNextLink(scheme, host, respHdr.Get("Link"))
	}
	if nextPath != "" {
		return nil, fmt.Errorf("incomplete OCI tag catalog: pagination limit of 5 pages reached with next page %s", nextPath)
	}
	return allTags, nil
}

var bearerParamRe = regexp.MustCompile(`([A-Za-z0-9_]+)="([^"]*)"`)

func (h *HelmClient) fetchOCIBearerToken(ctx context.Context, headerVal, username, password string) (string, error) {
	if !strings.HasPrefix(strings.ToLower(strings.TrimSpace(headerVal)), "bearer ") {
		return "", fmt.Errorf("unsupported WWW-Authenticate header: %q", headerVal)
	}
	params := map[string]string{}
	for _, m := range bearerParamRe.FindAllStringSubmatch(headerVal, -1) {
		params[strings.ToLower(m[1])] = m[2]
	}
	realm := params["realm"]
	if realm == "" {
		return "", fmt.Errorf("missing bearer realm in %q", headerVal)
	}
	u, err := url.Parse(realm)
	if err != nil {
		return "", fmt.Errorf("invalid realm URL %q: %w", realm, err)
	}
	q := u.Query()
	if params["service"] != "" {
		q.Set("service", params["service"])
	}
	if params["scope"] != "" {
		q.Set("scope", params["scope"])
	}
	u.RawQuery = q.Encode()

	tokenClient := h.http
	if username != "" || password != "" {
		tokenClient = h.http.WithBasicAuth(username, password)
	}
	var resp struct {
		Token       string `json:"token"`
		AccessToken string `json:"access_token"`
	}
	if err := tokenClient.GetJSON(ctx, u.String(), &resp); err != nil {
		return "", err
	}
	if resp.Token != "" {
		return resp.Token, nil
	}
	if resp.AccessToken != "" {
		return resp.AccessToken, nil
	}
	return "", fmt.Errorf("empty bearer token from %s", u.String())
}

func parseNextLink(scheme, host, linkHdr string) string {
	if linkHdr == "" {
		return ""
	}
	start := strings.IndexByte(linkHdr, '<')
	end := strings.IndexByte(linkHdr, '>')
	if start < 0 || end <= start {
		return ""
	}
	rel := strings.ToLower(linkHdr[end+1:])
	if !strings.Contains(rel, `rel="next"`) && !strings.Contains(rel, "rel=next") {
		return ""
	}
	link := linkHdr[start+1 : end]
	if strings.HasPrefix(link, "http://") || strings.HasPrefix(link, "https://") {
		return link
	}
	if !strings.HasPrefix(link, "/") {
		link = "/" + link
	}
	return fmt.Sprintf("%s://%s%s", scheme, host, link)
}

func LatestChartVersion(catalog HelmRepoCatalog, chartName string) (ChartVersionInfo, bool) {
	entries := catalog.Charts[chartName]
	if len(entries) == 0 {
		return ChartVersionInfo{}, false
	}
	var best InfoPair
	found := false
	for _, entry := range entries {
		v, err := semver.Parse(entry.Version)
		if err != nil || v.IsPrerelease() {
			continue
		}
		if !found || semver.Compare(v, best.ver) > 0 {
			best = InfoPair{ver: v, info: entry}
			found = true
		}
	}
	return best.info, found
}

type InfoPair struct {
	ver  semver.Version
	info ChartVersionInfo
}

func IsChartVersionDeprecated(catalog HelmRepoCatalog, chartName, version string) bool {
	for _, entry := range catalog.Charts[chartName] {
		if entry.Version == version && entry.Deprecated {
			return true
		}
	}
	return false
}

// ScanGitOpsRepo scans a Flux GitOps directory (Flux kustomizations / HelmReleases) for HelmRelease and HelmRepository manifests.
func ScanGitOpsRepo(repoPath string, clusters []string) (GitOpsSnapshot, error) {
	if strings.TrimSpace(repoPath) == "" {
		return GitOpsSnapshot{}, nil
	}
	info, err := os.Stat(repoPath)
	if err != nil {
		return GitOpsSnapshot{}, fmt.Errorf("stat gitops repo %s: %w", repoPath, err)
	}
	if !info.IsDir() {
		return GitOpsSnapshot{}, fmt.Errorf("gitops path %s is not a directory", repoPath)
	}

	kustomizeAllowedByDir := map[string]map[string]bool{}
	var snap GitOpsSnapshot
	err = filepath.WalkDir(repoPath, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.IsDir() {
			if d.Name() == ".git" {
				return filepath.SkipDir
			}
			if allowed, ok := readKustomizationResources(path); ok {
				kustomizeAllowedByDir[path] = allowed
			}
			return nil
		}
		ext := strings.ToLower(filepath.Ext(d.Name()))
		if ext != ".yaml" && ext != ".yml" {
			return nil
		}
		lower := strings.ToLower(d.Name())
		if lower == "kustomization.yaml" || lower == "kustomization.yml" {
			return nil
		}
		if strings.HasSuffix(lower, ".sops.yaml") || strings.HasSuffix(lower, ".enc.yaml") {
			return nil
		}
		dir := filepath.Dir(path)
		if allowed, hasKust := kustomizeAllowedByDir[dir]; hasKust {
			if !allowed[d.Name()] {
				return nil
			}
		}
		rel, err := filepath.Rel(repoPath, path)
		if err != nil {
			rel = path
		}
		relSlash := filepath.ToSlash(rel)
		raw, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		parseFluxManifests(relSlash, raw, clusters, &snap)
		return nil
	})
	return snap, err
}

func readKustomizationResources(dir string) (map[string]bool, bool) {
	for _, name := range []string{"kustomization.yaml", "kustomization.yml", "Kustomization"} {
		raw, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			continue
		}
		var kd struct {
			Resources []string `yaml:"resources"`
		}
		if err := yaml.Unmarshal(raw, &kd); err != nil {
			return nil, false
		}
		allowed := make(map[string]bool, len(kd.Resources))
		for _, r := range kd.Resources {
			r = strings.TrimSpace(r)
			r = strings.TrimPrefix(r, "./")
			if r != "" && !strings.Contains(r, "/") {
				allowed[r] = true
			}
		}
		return allowed, true
	}
	return nil, false
}

type genericFluxDoc struct {
	Kind     string `yaml:"kind"`
	Metadata struct {
		Name      string `yaml:"name"`
		Namespace string `yaml:"namespace"`
	} `yaml:"metadata"`
	Spec struct {
		Suspend bool   `yaml:"suspend"`
		Type    string `yaml:"type"`
		URL     string `yaml:"url"`
		Chart   struct {
			Spec struct {
				Chart     string `yaml:"chart"`
				Version   string `yaml:"version"`
				SourceRef struct {
					Name      string `yaml:"name"`
					Namespace string `yaml:"namespace"`
				} `yaml:"sourceRef"`
			} `yaml:"spec"`
		} `yaml:"chart"`
		Values struct {
			Image struct {
				Tag string `yaml:"tag"`
			} `yaml:"image"`
		} `yaml:"values"`
	} `yaml:"spec"`
}

func parseFluxManifests(relPath string, raw []byte, clusters []string, snap *GitOpsSnapshot) {
	dec := yaml.NewDecoder(strings.NewReader(string(raw)))
	for {
		var doc genericFluxDoc
		err := dec.Decode(&doc)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			break
		}
		switch doc.Kind {
		case "HelmRepository":
			if doc.Metadata.Name == "" || doc.Spec.URL == "" {
				continue
			}
			repoType := doc.Spec.Type
			if repoType == "" {
				if strings.HasPrefix(doc.Spec.URL, "oci://") {
					repoType = "oci"
				} else {
					repoType = "helm"
				}
			}
			for _, cl := range inferClustersFromPath(relPath, clusters) {
				snap.Repositories = append(snap.Repositories, GitOpsHelmRepo{
					Cluster:   cl,
					Name:      doc.Metadata.Name,
					Namespace: doc.Metadata.Namespace,
					Type:      repoType,
					URL:       doc.Spec.URL,
					FilePath:  relPath,
				})
			}
		case "HelmRelease":
			if doc.Metadata.Name == "" || doc.Spec.Chart.Spec.Chart == "" {
				continue
			}
			sourceNamespace := doc.Spec.Chart.Spec.SourceRef.Namespace
			if sourceNamespace == "" {
				sourceNamespace = doc.Metadata.Namespace
			}
			targetClusters := inferClustersFromPath(relPath, clusters)
			for _, cl := range targetClusters {
				snap.Releases = append(snap.Releases, GitOpsHelmRelease{
					Cluster:         cl,
					Name:            doc.Metadata.Name,
					Namespace:       doc.Metadata.Namespace,
					Chart:           doc.Spec.Chart.Spec.Chart,
					Version:         doc.Spec.Chart.Spec.Version,
					SourceName:      doc.Spec.Chart.Spec.SourceRef.Name,
					SourceNamespace: sourceNamespace,
					ImageTag:        doc.Spec.Values.Image.Tag,
					Suspended:       doc.Spec.Suspend,
					FilePath:        relPath,
				})
			}
		}
	}
}

func inferClustersFromPath(relPath string, clusters []string) []string {
	parts := strings.Split(relPath, "/")
	for _, part := range parts {
		for _, cl := range clusters {
			if part == cl {
				return []string{cl}
			}
		}
	}
	if len(clusters) == 0 {
		return []string{"default"}
	}
	return clusters
}
