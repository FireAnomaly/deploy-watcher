package semver

import (
	"fmt"

	masterminds "github.com/Masterminds/semver/v3"
)

// Satisfies reports whether a deployed version matches a Helm SemVer constraint.
// Build metadata does not affect precedence; prereleases require an explicit
// prerelease constraint, as in Helm's constraint implementation.
func Satisfies(version, constraint string) (bool, error) {
	c, err := masterminds.NewConstraint(constraint)
	if err != nil {
		return false, fmt.Errorf("invalid version constraint %q: %w", constraint, err)
	}
	v, err := masterminds.NewVersion(version)
	if err != nil {
		return false, fmt.Errorf("invalid deployed version %q: %w", version, err)
	}
	return c.Check(v), nil
}
