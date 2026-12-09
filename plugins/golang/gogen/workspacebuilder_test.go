package gogen

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"golang.org/x/mod/modfile"
)

func TestInheritRequirementsPreservesVersionConstraints(t *testing.T) {
	dst, err := modfile.Parse("go.mod", []byte("module generated\nrequire example.com/transport v1.8.0\nrequire example.com/tracing v1.2.0\n"), nil)
	if err != nil {
		t.Fatal(err)
	}
	src, err := modfile.Parse("go.mod", []byte("module runtime\nrequire example.com/transport v1.5.0\nrequire example.com/tracing v1.6.0\nrequire example.com/protobuf v1.3.0\n"), nil)
	if err != nil {
		t.Fatal(err)
	}
	inheritRequirements(dst, src)
	versions := map[string]string{}
	for _, r := range dst.Require {
		versions[r.Mod.Path] = r.Mod.Version
	}
	for name, want := range map[string]string{
		"example.com/transport": "v1.8.0", // do not downgrade an explicit plugin constraint
		"example.com/tracing":   "v1.6.0", // keep the source runtime's tested version
		"example.com/protobuf":  "v1.3.0", // do not discover @latest for generated imports
	} {
		if versions[name] != want {
			t.Errorf("%s = %s; want %s", name, versions[name], want)
		}
	}
}

func TestFinishReportsTidyFailure(t *testing.T) {
	w, err := NewWorkspaceBuilder(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	dir, err := w.CreateModule("example.com/broken", "v0.0.0")
	if err != nil {
		t.Fatal(err)
	}
	// A missing local replacement fails without contacting a module server.
	if err := os.WriteFile(filepath.Join(dir, "go.mod"), []byte("module example.com/broken\ngo 1.23.6\nreplace example.com/missing => ./missing\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "broken.go"), []byte("package broken\nimport _ \"example.com/missing\"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := w.Finish(); err == nil || !strings.Contains(err.Error(), "go mod tidy") {
		t.Fatalf("expected a reported tidy failure, got %v", err)
	}
}
