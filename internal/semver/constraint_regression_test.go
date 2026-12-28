package semver

import "testing"

func TestSatisfiesHelmConstraints(t *testing.T) {
	for _, tc := range []struct {
		constraint string
		version    string
		want       bool
	}{
		{"4.0.x", "4.0.17", true},
		{"4.0.x", "4.1.0", false},
		{"~1.2", "1.2.99", true},
		{"~1.2", "1.3.0", false},
		{">=1.0 <2.0", "1.9.9", true},
		{">=1.0 <2.0", "2.0.0", false},
		{"^0.2.3", "0.2.9", true},
		{"^0.2.3", "0.3.0", false},
		{"1.2.3", "v1.2.3+build.7", true},
		{"1.2.3", "1.2.4", false},
		{"1.2.3", "1.2.3-rc.1", false},
		{">=1.2.3-rc.1 <2.0.0", "1.2.3-rc.2", true},
		{"1.0 - 1.2 || >=2.3.0 <2.4.0", "2.3.5", true},
		{"1.0 - 1.2 || >=2.3.0 <2.4.0", "2.2.0", false},
	} {
		t.Run(tc.constraint+"/"+tc.version, func(t *testing.T) {
			got, err := Satisfies(tc.version, tc.constraint)
			if err != nil || got != tc.want {
				t.Fatalf("Satisfies(%q, %q) = %v, %v; want %v", tc.version, tc.constraint, got, err, tc.want)
			}
		})
	}
}

func TestSatisfiesRejectsInvalidInputs(t *testing.T) {
	for _, tc := range [][2]string{{"1.2.3", "not a range"}, {"not a version", ">=1.0"}, {"1.2.3", ">=1.0 nope"}} {
		if _, err := Satisfies(tc[0], tc[1]); err == nil {
			t.Errorf("Satisfies(%q, %q) succeeded", tc[0], tc[1])
		}
	}
}
