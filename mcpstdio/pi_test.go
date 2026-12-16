package mcpstdio

import (
	"testing"

	"github.com/yasyf/cc-interact/delivery"
)

func TestResolveScopePiProjectDir(t *testing.T) {
	t.Setenv(delivery.PiProjectDirEnv, "/tmp/pi-proj")
	t.Setenv("CURSOR_PROJECT_DIR", "/tmp/cursor-proj")
	if got := ResolveScope(""); got != "/tmp/pi-proj" {
		t.Fatalf("ResolveScope(\"\") = %q, want /tmp/pi-proj", got)
	}
}
