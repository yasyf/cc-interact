package delivery

import (
	"context"
	"os"
	"strings"
	"time"
)

// HarnessEnv overrides harness auto-detection when set to a known Harness value.
const HarnessEnv = "CC_INTERACT_HARNESS"

// Harness identifies the active coding-agent runtime surface.
type Harness string

const (
	// HarnessClaudeCode is Claude Code (default delivery: ClaudeChannelSink).
	HarnessClaudeCode Harness = "claude-code"
	// HarnessCursorIDE is Cursor Agents Window / Desktop IDE (default delivery: CursorMcpAppSink).
	HarnessCursorIDE Harness = "cursor-ide"
	// HarnessCursorCloud is a Cursor Cloud Agent VM (default delivery: CursorCloudSteerSink).
	HarnessCursorCloud Harness = "cursor-cloud"
	// HarnessCursorCLI is the cursor-agent CLI (default delivery: WatchStreamSink).
	HarnessCursorCLI Harness = "cursor-cli"
	HarnessPi        Harness = "pi"
	// HarnessUnknown indicates no harness markers were detected.
	HarnessUnknown Harness = "unknown"
)

const (
	PiSessionEnv     = "PI_SESSION_ID"
	PiCodingAgentEnv = "PI_CODING_AGENT_DIR"
	PiProjectDirEnv  = "PI_PROJECT_DIR"
)

const sessionSocketTimeout = 2 * time.Second

// CurrentHarness detects the active harness from the current process environment.
func CurrentHarness() Harness {
	return DetectHarness(os.Getenv)
}

func IsPi() bool {
	return CurrentHarness() == HarnessPi
}

// DetectHarness classifies the active runtime from getenv. Explicit
// CC_INTERACT_HARNESS wins; Cursor Cloud (CURSOR_AGENT_SOCKET) takes precedence
// over Cursor CLI/IDE; Claude Code markers select HarnessClaudeCode.
func DetectHarness(getenv func(string) string) Harness {
	if override := Harness(strings.TrimSpace(getenv(HarnessEnv))); override != "" {
		switch override {
		case HarnessClaudeCode, HarnessCursorIDE, HarnessCursorCloud, HarnessCursorCLI, HarnessPi:
			return override
		}
	}
	if getenv(PiSessionEnv) != "" || getenv(PiCodingAgentEnv) != "" || getenv(PiProjectDirEnv) != "" {
		return HarnessPi
	}
	if getenv(CursorAgentSocketEnv) != "" {
		return HarnessCursorCloud
	}
	if getenv("CURSOR_AGENT") != "" || getenv("CURSOR_CLI") != "" {
		return HarnessCursorCLI
	}
	if getenv("CURSOR_VERSION") != "" || getenv("CURSOR_PROJECT_DIR") != "" ||
		getenv("CURSOR_PLUGIN_ROOT") != "" || getenv("CURSOR_TRANSCRIPT_PATH") != "" {
		return HarnessCursorIDE
	}
	if getenv("CLAUDE_CODE_SESSION_ID") != "" || getenv("CLAUDECODE") != "" || getenv("CLAUDE_PLUGIN_ROOT") != "" {
		return HarnessClaudeCode
	}
	return HarnessUnknown
}

// DefaultSinkName returns the default DeliverySink Name for h. Claude Code and
// unknown harnesses default to ClaudeChannelSink to preserve 100% CC compatibility.
func DefaultSinkName(h Harness) string {
	switch h {
	case HarnessCursorIDE:
		return CursorMcpAppSinkName
	case HarnessCursorCloud:
		return CursorCloudSteerSinkName
	case HarnessCursorCLI:
		return WatchStreamSinkName
	case HarnessPi:
		return AgentCoreSinkName
	default:
		return ClaudeChannelSinkName
	}
}

// ResolveSessionID resolves a session identifier in priority order:
// explicit flagSession, each consumer env var in extraEnvNames,
// $CLAUDE_CODE_SESSION_ID, and finally the Cursor Cloud Agent bcId from
// $CURSOR_AGENT_SOCKET (queried only when that env var is set).
func ResolveSessionID(ctx context.Context, flagSession string, extraEnvNames ...string) string {
	return resolveSessionID(ctx, flagSession, os.Getenv, ReadCursorAgentID, extraEnvNames...)
}

func resolveSessionID(
	ctx context.Context,
	flagSession string,
	getenv func(string) string,
	readAgentID func(context.Context, string) (string, error),
	extraEnvNames ...string,
) string {
	if s := strings.TrimSpace(flagSession); s != "" {
		return s
	}
	for _, name := range extraEnvNames {
		if s := strings.TrimSpace(getenv(name)); s != "" {
			return s
		}
	}
	if s := strings.TrimSpace(getenv(PiSessionEnv)); s != "" {
		return s
	}
	if s := strings.TrimSpace(getenv("CLAUDE_CODE_SESSION_ID")); s != "" {
		return s
	}
	if sock := strings.TrimSpace(getenv(CursorAgentSocketEnv)); sock != "" {
		reqCtx, cancel := context.WithTimeout(ctx, sessionSocketTimeout)
		defer cancel()
		if id, err := readAgentID(reqCtx, sock); err == nil && id != "" {
			return id
		}
	}
	return ""
}
