package main

import (
	"math"
	"os"
	"testing"
	"time"
)

func TestNormalizePathsPreservesSpecialCharsAndGlobs(t *testing.T) {
	tests := []struct {
		input    string
		wantPath string
		wantNN   string
	}{
		{"/dir/part-?????.parquet", "/dir/part-?????.parquet", ""},
		{"/dir/100%done#1.txt", "/dir/100%done#1.txt", ""},
		{"hdfs://nn1:9000/a/b?c#d", "/a/b?c#d", "nn1:9000"},
		{"hdfs://nn1:9000", "/", "nn1:9000"},
		{"relative/file:1.txt", "relative/file:1.txt", ""},
	}

	for _, tc := range tests {
		paths, nn, err := normalizePaths([]string{tc.input})
		if err != nil {
			t.Fatalf("normalizePaths(%q): unexpected error: %v", tc.input, err)
		}
		if len(paths) != 1 || paths[0] != tc.wantPath || nn != tc.wantNN {
			t.Errorf("normalizePaths(%q) = (%v, %q), want ([%q], %q)",
				tc.input, paths, nn, tc.wantPath, tc.wantNN)
		}
	}
}

func TestHasGlob(t *testing.T) {
	cases := []struct {
		in   string
		want bool
	}{
		{"/a/b/c.txt", false},
		{"/a/*/c.txt", true},
		{"/a/part-???.parquet", true},
		{"/a/[0-9].txt", true},
		{`/a/\*literal`, false},
		{`/a/\\*glob`, true},
	}

	for _, tc := range cases {
		if got := hasGlob(tc.in); got != tc.want {
			t.Errorf("hasGlob(%q) = %v, want %v", tc.in, got, tc.want)
		}
	}
}

func TestParseCheckpointTimeWithSuffix(t *testing.T) {
	for _, name := range []string{"261206140000", "261206140000-1", "261206140000-42", "2612061400"} {
		if _, ok := parseCheckpointTime(name); !ok {
			t.Errorf("parseCheckpointTime(%q) = false, want true", name)
		}
	}
	for _, name := range []string{"Current", "not-a-timestamp", "261206140000-abc"} {
		if _, ok := parseCheckpointTime(name); ok {
			t.Errorf("parseCheckpointTime(%q) = true, want false", name)
		}
	}
}

func TestFormatPOSIXMode(t *testing.T) {
	cases := []struct {
		mode os.FileMode
		want string
	}{
		{os.ModeDir | os.ModeSticky | 0777, "drwxrwxrwt"},
		{os.ModeSticky | 0644, "-rw-r--r-T"},
		{os.ModeSetuid | os.ModeSetgid | 0755, "-rwsr-sr-x"},
		{os.ModeSetuid | 0644, "-rwSr--r--"},
		{os.ModeSymlink | 0777, "lrwxrwxrwx"},
	}

	for _, tc := range cases {
		if got := formatPOSIXMode(tc.mode); got != tc.want {
			t.Errorf("formatPOSIXMode(%v) = %q, want %q", tc.mode, got, tc.want)
		}
	}
}

func TestFormatBytesAndBinarySizeEdgeCases(t *testing.T) {
	if got := formatBytes(1024); got != "1.0K" {
		t.Errorf("formatBytes(1024) = %q, want 1.0K", got)
	}
	if got := formatBytes(1024 * 1024); got != "1.0M" {
		t.Errorf("formatBytes(1MiB) = %q, want 1.0M", got)
	}
	if got := formatBinarySize(math.MinInt64, 2); got != "-8 E" {
		t.Errorf("formatBinarySize(MinInt64) = %q, want -8 E", got)
	}
}

func TestParseCpArgsShortClustersAndMerging(t *testing.T) {
	args, preserve, err := parseCpArgs([]string{"-pf", "/src", "/dst"})
	if err != nil {
		t.Fatalf("parseCpArgs(-pf): %v", err)
	}
	if len(args) != 3 || args[0] != "-f" {
		t.Errorf("args = %v, want [-f /src /dst]", args)
	}
	if !preserve.timestamps || !preserve.ownership || !preserve.permissions {
		t.Errorf("preserve = %+v, want default preserve attrs", preserve)
	}

	// -px followed by -p must preserve xattr as well as default attrs.
	_, preserve, err = parseCpArgs([]string{"-px", "-p", "/src", "/dst"})
	if err != nil {
		t.Fatalf("parseCpArgs(-px -p): %v", err)
	}
	if !preserve.xattr || !preserve.timestamps {
		t.Errorf("preserve = %+v, want xattr and timestamps", preserve)
	}
}

func TestStripBoolFlagStopsAtDoubleDash(t *testing.T) {
	out, found := stripBoolFlag([]string{"rm", "--", "-skipTrash"}, "-skipTrash")
	if found {
		t.Error("expected -skipTrash after -- not to be stripped")
	}
	if len(out) != 3 || out[2] != "-skipTrash" {
		t.Errorf("out = %v, want [rm -- -skipTrash]", out)
	}
}

func TestIsValidTimeRejectsUnixEpochZero(t *testing.T) {
	if isValidTime(time.Time{}) {
		t.Error("zero time must not be valid")
	}
	if isValidTime(time.Unix(0, 0)) {
		t.Error("Unix epoch 0 (HDFS disabled access time) must not be valid")
	}
	if !isValidTime(time.Unix(1700000000, 0)) {
		t.Error("non-zero timestamp must be valid")
	}
}
