package cmd

import (
	"bytes"
	"context"
	"encoding/json"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/spf13/cobra"

	"github.com/yasyf/cc-interact/channel"
	"github.com/yasyf/cc-interact/daemon"
	"github.com/yasyf/cc-interact/delivery"
	"github.com/yasyf/cc-interact/mcpstdio"
)

func TestMCPStdioCmdZeroConfigReusesChannelToolsWithoutClaudeChannelCapability(t *testing.T) {
	spec, _ := fakeDaemon(t, func(daemon.Envelope) daemon.Reply {
		return daemon.Reply{OK: true}
	})

	sockDir, err := os.MkdirTemp("/tmp", "cci-cmd-mcp-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(sockDir) })
	sockPath := filepath.Join(sockDir, "api.sock")
	ln, err := net.Listen("unix", sockPath)
	if err != nil {
		t.Fatal(err)
	}
	metaSrv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("bc-cmd-stdio-7"))
	})}
	go func() { _ = metaSrv.Serve(ln) }()
	t.Cleanup(func() { _ = metaSrv.Close(); _ = ln.Close() })

	t.Setenv("CLAUDE_CODE_SESSION_ID", "")
	t.Setenv(delivery.CursorAgentSocketEnv, sockPath)
	t.Setenv("CURSOR_PROJECT_DIR", "/cursor/repo")

	var gotSession, gotScope string
	d := testDeps(spec)
	d.ChannelTools = func(_ context.Context, session, scope string) ([]channel.Tool, string, string, error) {
		gotSession, gotScope = session, scope
		return []channel.Tool{{
			Name:        "ping_domain",
			Description: "test tool",
			InputSchema: map[string]any{"type": "object"},
			Handler: func(_ context.Context, _ json.RawMessage, _ func(string)) (string, bool) {
				return "domain-ok", false
			},
		}}, "notifications/claude/channel", "cursor instructions", nil
	}

	root := &cobra.Command{Use: "cc-test"}
	root.AddCommand(MCPStdioCmd(d, MCPStdioConfig{}))
	in := strings.Join([]string{
		`{"jsonrpc":"2.0","id":1,"method":"initialize"}`,
		`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"ping_domain"}}`,
	}, "\n")
	var out bytes.Buffer
	root.SetArgs([]string{"mcp-stdio"})
	root.SetIn(strings.NewReader(in))
	root.SetOut(&out)
	root.SetErr(&bytes.Buffer{})

	if err := root.ExecuteContext(context.Background()); err != nil {
		t.Fatalf("mcp-stdio execute: %v", err)
	}
	if gotSession != "bc-cmd-stdio-7" || gotScope != "/cursor/repo" {
		t.Fatalf("ChannelTools saw session=%q scope=%q, want bc-cmd-stdio-7 / /cursor/repo", gotSession, gotScope)
	}

	dec := json.NewDecoder(&out)
	var replies []map[string]any
	for {
		var m map[string]any
		if err := dec.Decode(&m); err != nil {
			break
		}
		replies = append(replies, m)
	}
	if len(replies) != 2 {
		t.Fatalf("got %d replies, want 2: %+v", len(replies), replies)
	}
	var initReply, callReply map[string]any
	for _, r := range replies {
		switch r["id"].(float64) {
		case 1:
			initReply = r
		case 2:
			callReply = r
		}
	}
	initResult := initReply["result"].(map[string]any)
	caps := initResult["capabilities"].(map[string]any)
	if _, hasExp := caps["experimental"]; hasExp {
		t.Fatalf("mcp-stdio must omit experimental.claude/channel: %+v", caps)
	}
	if initResult["instructions"] != "cursor instructions" {
		t.Fatalf("instructions = %v, want cursor instructions", initResult["instructions"])
	}
	text := callReply["result"].(map[string]any)["content"].([]any)[0].(map[string]any)["text"]
	if text != "domain-ok" {
		t.Fatalf("tool call result = %v, want domain-ok", text)
	}
}

func TestMCPStdioCmdCustomSetupUsesOpTool(t *testing.T) {
	spec, rec := fakeDaemon(t, func(env daemon.Envelope) daemon.Reply {
		return daemon.Reply{OK: true, Body: json.RawMessage(`{"echo":` + string(env.Body) + `}`)}
	})
	d := testDeps(spec)

	root := &cobra.Command{Use: "cc-present"}
	root.AddCommand(MCPStdioCmd(d, MCPStdioConfig{
		Use:            "mcp",
		SessionEnvVars: []string{"CC_PRESENT_SESSION_ID"},
		Setup: func(_ context.Context, caller *mcpstdio.DaemonCaller, _, _ string) (MCPStdioSetup, error) {
			return MCPStdioSetup{
				Tools: []channel.Tool{
					caller.OpTool(mcpstdio.OpToolSpec{
						Name:        "present_push",
						Description: "Push board payload",
						InputSchema: map[string]any{"type": "object"},
						Op:          "push",
					}),
				},
			}, nil
		},
	}))

	t.Setenv("CC_PRESENT_SESSION_ID", "pres-42")
	var out bytes.Buffer
	root.SetArgs([]string{"mcp", "--cwd", "/work/app"})
	root.SetIn(strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"present_push","arguments":{"title":"Demo"}}}` + "\n"))
	root.SetOut(&out)
	root.SetErr(&bytes.Buffer{})

	if err := root.ExecuteContext(context.Background()); err != nil {
		t.Fatalf("mcp execute: %v", err)
	}
	env := rec.last()
	if env.Op != "push" || env.Session != "pres-42" || env.Scope != "/work/app" {
		t.Fatalf("daemon envelope = %+v", env)
	}
	if !strings.Contains(out.String(), `\"title\":\"Demo\"`) {
		t.Fatalf("stdout = %q, want echoed payload", out.String())
	}
}
