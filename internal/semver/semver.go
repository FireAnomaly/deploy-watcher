package semver

import (
	"fmt"
	"strconv"
	"strings"
)

type Version struct {
	Raw        string
	Major      int
	Minor      int
	Patch      int
	Prerelease string
	Build      string
}

func (v Version) IsPrerelease() bool {
	return v.Prerelease != ""
}

func (v Version) String() string {
	base := fmt.Sprintf("%d.%d.%d", v.Major, v.Minor, v.Patch)
	if v.Prerelease != "" {
		base += "-" + v.Prerelease
	}
	return base
}

func Parse(raw string) (Version, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return Version{}, fmt.Errorf("empty version")
	}
	orig := s
	s = strings.TrimPrefix(s, "v")

	var build string
	if idx := strings.IndexByte(s, '+'); idx >= 0 {
		build = s[idx+1:]
		s = s[:idx]
	}

	var pre string
	if idx := strings.IndexByte(s, '-'); idx >= 0 {
		pre = s[idx+1:]
		s = s[:idx]
	}

	parts := strings.Split(s, ".")
	if len(parts) < 2 || len(parts) > 3 {
		return Version{}, fmt.Errorf("invalid semver %q", orig)
	}
	maj, err := strconv.Atoi(parts[0])
	if err != nil || maj < 0 {
		return Version{}, fmt.Errorf("invalid major in %q", orig)
	}
	min, err := strconv.Atoi(parts[1])
	if err != nil || min < 0 {
		return Version{}, fmt.Errorf("invalid minor in %q", orig)
	}
	pat := 0
	if len(parts) == 3 {
		pat, err = strconv.Atoi(parts[2])
		if err != nil || pat < 0 {
			return Version{}, fmt.Errorf("invalid patch in %q", orig)
		}
	}

	return Version{
		Raw:        orig,
		Major:      maj,
		Minor:      min,
		Patch:      pat,
		Prerelease: pre,
		Build:      build,
	}, nil
}

// Compare returns -1 if a < b, 0 if a == b, 1 if a > b (SemVer 2.0 precedence).
func Compare(a, b Version) int {
	if a.Major != b.Major {
		return cmpInt(a.Major, b.Major)
	}
	if a.Minor != b.Minor {
		return cmpInt(a.Minor, b.Minor)
	}
	if a.Patch != b.Patch {
		return cmpInt(a.Patch, b.Patch)
	}
	if a.Prerelease == "" && b.Prerelease == "" {
		return 0
	}
	if a.Prerelease == "" {
		return 1
	}
	if b.Prerelease == "" {
		return -1
	}
	ap := strings.Split(a.Prerelease, ".")
	bp := strings.Split(b.Prerelease, ".")
	n := min(len(ap), len(bp))
	for i := range n {
		if ap[i] == bp[i] {
			continue
		}
		ai, aErr := strconv.Atoi(ap[i])
		bi, bErr := strconv.Atoi(bp[i])
		switch {
		case aErr == nil && bErr == nil:
			return cmpInt(ai, bi)
		case aErr == nil:
			return -1 // numeric identifiers have lower precedence than non-numeric
		case bErr == nil:
			return 1
		default:
			if ap[i] < bp[i] {
				return -1
			}
			return 1
		}
	}
	return cmpInt(len(ap), len(bp))
}

func DiffKind(current, latest Version) string {
	c := Compare(current, latest)
	if c == 0 {
		return "none"
	}
	if c > 0 {
		return "ahead"
	}
	if latest.Major > current.Major {
		return "major"
	}
	if latest.Minor > current.Minor {
		return "minor"
	}
	return "patch"
}

func LatestStable(candidates []string) (Version, bool) {
	var best Version
	found := false
	for _, raw := range candidates {
		v, err := Parse(raw)
		if err != nil || v.IsPrerelease() {
			continue
		}
		if !found || Compare(v, best) > 0 {
			best = v
			found = true
		}
	}
	return best, found
}

func cmpInt(a, b int) int {
	if a < b {
		return -1
	}
	if a > b {
		return 1
	}
	return 0
}
