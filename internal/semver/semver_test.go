package semver

import "testing"

func TestParseAndCompare(t *testing.T) {
	cases := []struct {
		a, b string
		want int
		diff string
	}{
		{"1.6.2", "1.6.2", 0, "none"},
		{"v1.6.2", "1.6.3", -1, "patch"},
		{"1.6.2", "1.7.0", -1, "minor"},
		{"1.13.1", "2.0.0", -1, "major"},
		{"1.2.0-rc.1", "1.2.0", -1, "patch"},
		{"1.2.0-alpha.1", "1.2.0-alpha.beta", -1, "patch"},
		{"2.0.0", "1.9.9", 1, "ahead"},
	}
	for _, tc := range cases {
		va, err := Parse(tc.a)
		if err != nil {
			t.Fatalf("Parse(%q): %v", tc.a, err)
		}
		vb, err := Parse(tc.b)
		if err != nil {
			t.Fatalf("Parse(%q): %v", tc.b, err)
		}
		if got := Compare(va, vb); got != tc.want {
			t.Errorf("Compare(%q, %q) = %d, want %d", tc.a, tc.b, got, tc.want)
		}
		if got := DiffKind(va, vb); got != tc.diff {
			t.Errorf("DiffKind(%q, %q) = %q, want %q", tc.a, tc.b, got, tc.diff)
		}
	}
}

func TestLatestStableSkipsPrereleaseAndInvalid(t *testing.T) {
	best, ok := LatestStable([]string{"latest", "v2.0.0-rc.1", "1.13.1", "1.14.0", "1.15.0-beta.2", "bad"})
	if !ok {
		t.Fatal("expected stable version")
	}
	if best.String() != "1.14.0" {
		t.Fatalf("got %q, want 1.14.0", best.String())
	}
}
