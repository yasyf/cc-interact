package ccinteract

import (
	"bytes"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const maxGoSourceLines = 12797

func TestSourceLineBudget(t *testing.T) {
	total := 0
	err := filepath.WalkDir(".", func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.IsDir() {
			name := d.Name()
			if path != "." && (strings.HasPrefix(name, ".") || name == "testdata" || name == "web" || name == "node_modules") {
				return filepath.SkipDir
			}
			return nil
		}
		name := d.Name()
		if !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			return nil
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		lines := bytes.Count(data, []byte{'\n'})
		if len(data) > 0 && data[len(data)-1] != '\n' {
			lines++
		}
		total += lines
		return nil
	})
	if err != nil {
		t.Fatalf("WalkDir: %v", err)
	}
	if total == 0 {
		t.Fatal("counted 0 Go source lines")
	}
	if total > maxGoSourceLines {
		over := total - maxGoSourceLines
		t.Fatalf(`Go source lines = %d, exceeds cap %d (+%d); justify any cap raise with "LOC cap +%d: why"`, total, maxGoSourceLines, over, over)
	}
}
