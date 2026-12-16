package cmd

import (
	"testing"

	"github.com/yasyf/cc-interact/delivery"
)

func TestMustCwdPiProjectDir(t *testing.T) {
	t.Setenv(delivery.PiProjectDirEnv, "/tmp/pi-workspace")
	if got := mustCwd(""); got != "/tmp/pi-workspace" {
		t.Fatalf("mustCwd(\"\") = %q, want /tmp/pi-workspace", got)
	}
	if got := mustCwd("/explicit"); got != "/explicit" {
		t.Fatalf("mustCwd(\"/explicit\") = %q, want /explicit", got)
	}
}
