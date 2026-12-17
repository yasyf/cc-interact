// Package cmd provides reusable cobra command constructors for cc-interact's
// substrate: the long-lived daemon, the SSE watch consumer, status/stop control,
// and the hidden Claude Code hook + channel entry points. Each constructor takes
// a Deps so the consumer composes its own command tree and layers domain
// commands on top; the substrate carries no domain concepts. Every command is a
// thin shell around the daemon control client and the stream consumer.
package cmd

import (
	"context"
	"encoding/json"
	"io"
	"os"

	"github.com/yasyf/cc-interact/channel"
	"github.com/yasyf/cc-interact/channelsetup"
	"github.com/yasyf/cc-interact/daemon"
	"github.com/yasyf/cc-interact/delivery"
	"github.com/yasyf/cc-interact/procs"
	"github.com/yasyf/daemonkit/paths"
)

// Deps is the host wiring every substrate command shares. The consumer builds it
// once and passes it to each constructor; the closures bridge to the host's own
// daemon launcher, control client, window identity, and domain channel tools.
type Deps struct {
	// Paths is the state-directory layout, used to locate per-consumer SSE cursors.
	Paths paths.Paths
	// Version is this binary's build version, advertised in the channel server's
	// initialize handshake.
	Version string
	// Plugin is the Claude Code plugin this binary ships in. A toolless channel
	// server finds newer installs of it in the plugin cache, and ChannelCheckCmd
	// reconnects its ChannelServer.
	Plugin channelsetup.Plugin
	// NewClient opens an exact-build persistent control session.
	NewClient func(ctx context.Context) (*daemon.Client, error)
	// EnsureCurrent lazily starts or upgrades the daemon, blocking until a
	// current one answers (daemon.Launcher.EnsureCurrent).
	EnsureCurrent func(ctx context.Context) error
	// EnsureCurrentIfRunning upgrades a running daemon but never cold-starts one —
	// for hooks, which must not boot daemons (daemon.Launcher.EnsureCurrentIfRunning).
	EnsureCurrentIfRunning func(ctx context.Context) error
	// Stop drains the daemon and removes its LaunchAgent (daemon.Launcher.Stop).
	// An already stopped daemon is success.
	Stop func(ctx context.Context) error
	// ClaudePID resolves the window identity stamped on every envelope (typically
	// procs.ClaudePID). 0 is a pid-less consumer outside any Claude window.
	ClaudePID func() int
	// WindowAlive reports whether a window pid still lives (typically
	// procs.LiveClaude). A pid-bound stream consumer exits once its window dies;
	// nil means consumers never self-terminate on window death.
	WindowAlive func(pid int) bool
	// TerminalEvent reports whether an event type ends a watch (cc-review: "submit").
	TerminalEvent func(eventType string) bool
	// ChannelEvent reports whether the channel server pushes an event type to the
	// agent; the stream cursor advances past the rest. nil pushes every type.
	ChannelEvent func(eventType string) bool
	// ChannelResumesLive starts each channel attach at the subject's stream head,
	// skipping events logged while no channel was attached. Set it only when
	// another path delivers those events; reconnects within one channel process
	// still replay their gap.
	ChannelResumesLive bool
	// Serve runs the long-lived daemon (consumer builds daemon.New(Config).Serve).
	Serve func(ctx context.Context) error
	// ChannelTools supplies the channel server's domain tools, the JSON-RPC method
	// each subject event is pushed under (notifications/claude/channel, the only
	// method Claude Code turns into a <channel> tag; it drops any other without an
	// error), and optional instructions folded into the agent's prompt at initialize, built against the resolved session and scope
	// (cc-review supplies its review tools and channel guidance).
	ChannelTools func(ctx context.Context, session, scope string) (tools []channel.Tool, notifyMethod, instructions string, err error)
}

// hookInput is the subset of a Claude Code hook's stdin JSON the substrate hooks
// read.
type hookInput struct {
	SessionID            string          `json:"session_id"`
	Cwd                  string          `json:"cwd"`
	AgentID              string          `json:"agent_id"`
	AgentType            string          `json:"agent_type"`
	TranscriptPath       string          `json:"transcript_path"`
	AgentTranscriptPath  string          `json:"agent_transcript_path"`
	LastAssistantMessage string          `json:"last_assistant_message"`
	ToolName             string          `json:"tool_name"`
	ToolInput            json.RawMessage `json:"tool_input"`
	ToolResponse         json.RawMessage `json:"tool_response"`
	ToolUseID            string          `json:"tool_use_id"`
}

// readHookInput parses a hook's stdin JSON, tolerating an empty body.
func readHookInput(r io.Reader) hookInput {
	b, err := io.ReadAll(r)
	if err != nil || len(b) == 0 {
		return hookInput{}
	}
	var in hookInput
	_ = json.Unmarshal(b, &in)
	return in
}

// mustCwd returns cwd, defaulting to the process working directory.
func mustCwd(cwd string) string {
	if cwd != "" {
		return cwd
	}
	if procs.CurrentWindow().Harness != procs.HarnessClaude {
		if d := os.Getenv(delivery.PiProjectDirEnv); d != "" {
			return d
		}
	}
	d, _ := os.Getwd()
	return d
}

func (d Deps) windowOwner() (int, func(int) bool) {
	return d.resolveWindow(procs.CurrentWindow, procs.LivePi)
}

func (d Deps) resolveWindow(current func() procs.Window, livePi func(int) bool) (int, func(int) bool) {
	var pid int
	if d.ClaudePID != nil {
		pid = d.ClaudePID()
	}
	if pid != 0 {
		if d.WindowAlive == nil {
			return pid, nil
		}
		if w := current(); w.Harness == procs.HarnessPi && w.PID == pid {
			return pid, livePi
		}
		return pid, d.WindowAlive
	}
	if w := current(); w.Harness == procs.HarnessPi && w.PID != 0 {
		if d.WindowAlive == nil {
			return w.PID, nil
		}
		return w.PID, livePi
	}
	return 0, d.WindowAlive
}

func (d Deps) windowPID() int {
	pid, _ := d.windowOwner()
	return pid
}
