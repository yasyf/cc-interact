package mcpstdio

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/yasyf/cc-interact/channel"
	"github.com/yasyf/cc-interact/daemon"
	"github.com/yasyf/cc-interact/delivery"
	"github.com/yasyf/cc-interact/event"
	"github.com/yasyf/cc-interact/internal/testhome"
	"github.com/yasyf/cc-interact/subject"
	"github.com/yasyf/daemonkit"
	"github.com/yasyf/daemonkit/paths"
)

func TestResolveScopePriority(t *testing.T) {
	cases := []struct {
		name  string
		cwd   string
		env   map[string]string
		getwd string
		want  string
	}{
		{name: "explicit flag wins", cwd: "/flag", env: map[string]string{"CURSOR_PROJECT_DIR": "/cursor", "CLAUDE_PROJECT_DIR": "/claude"}, getwd: "/wd", want: "/flag"},
		{name: "cursor project dir next", env: map[string]string{"CURSOR_PROJECT_DIR": "/cursor", "CLAUDE_PROJECT_DIR": "/claude"}, getwd: "/wd", want: "/cursor"},
		{name: "claude project dir fallback", env: map[string]string{"CLAUDE_PROJECT_DIR": "/claude"}, getwd: "/wd", want: "/claude"},
		{name: "getwd fallback", env: map[string]string{}, getwd: "/wd", want: "/wd"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := resolveScope(tc.cwd, func(k string) string { return tc.env[k] }, func() (string, error) { return tc.getwd, nil })
			if got != tc.want {
				t.Fatalf("resolveScope = %q, want %q", got, tc.want)
			}
		})
	}
}

type safeBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *safeBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *safeBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// TestBridgeIntegrationWithDaemonAndCursorMcpApp proves a downstream daemon
// (like cc-present) can expose stdio MCP cleanly on Cursor without
// headersHelper or Claude Code channel capabilities: tool calls hit the daemon
// over its Unix socket reusing one client identity, SSE events stream into
// CursorMcpAppSink, and MCP App polling/interactions round-trip against the
// real SQLite event log.
func TestBridgeIntegrationWithDaemonAndCursorMcpApp(t *testing.T) {
	home, err := os.MkdirTemp("/tmp", "cci-mcpstdio-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(home) })
	testhome.Set(t, home)

	// Fake CURSOR_AGENT_SOCKET providing a bcId when --session is omitted.
	sockDir, err := os.MkdirTemp("/tmp", "cci-mcpstdio-sock-")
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
		_, _ = w.Write([]byte("bc-cursor-stdio-1"))
	})}
	go func() { _ = metaSrv.Serve(ln) }()
	t.Cleanup(func() { _ = metaSrv.Close(); _ = ln.Close() })

	t.Setenv("CLAUDE_CODE_SESSION_ID", "")
	t.Setenv(delivery.CursorAgentSocketEnv, sockPath)
	t.Setenv("CURSOR_PROJECT_DIR", "/workspace/demo")

	appPaths := paths.Paths{App: ".cc-mcpstdio-test"}
	if err := appPaths.EnsureStateDir(); err != nil {
		t.Fatal(err)
	}
	spec := daemon.Spec(daemonkit.Daemon{Label: "cci-mcpstdio-live"})
	srv, err := daemon.New(daemon.Config{
		AppName:        "cc-mcpstdio-test",
		Paths:          appPaths,
		Daemon:         spec,
		RuntimeBuild:   "1.0.0",
		ActiveStatuses: []string{"open"},
	})
	if err != nil {
		t.Fatalf("daemon.New: %v", err)
	}

	const (
		opStart    daemon.Op = "start"
		opInteract daemon.Op = "interact"
	)
	var (
		sawMu      sync.Mutex
		sawSession string
		sawScope   string
	)
	srv.Register(opStart, func(hc daemon.HandlerCtx) daemon.Reply {
		sawMu.Lock()
		sawSession, sawScope = hc.Env.Session, hc.Scope
		sawMu.Unlock()
		s, _, err := hc.Subjects.Start(hc.Ctx, hc.Window, hc.Scope, "board-demo", subject.Lifecycle{Initial: "open", Closed: "closed"}, false)
		if err != nil {
			return daemon.Reply{OK: false, Error: err.Error()}
		}
		body, _ := json.Marshal(map[string]any{"subject_id": s.ID, "http_port": hc.HTTPPort})
		return daemon.Reply{OK: true, SubjectID: s.ID, HTTPPort: hc.HTTPPort, Body: body}
	})
	srv.Register(opInteract, func(hc daemon.HandlerCtx) daemon.Reply {
		var req delivery.AppInteraction
		if err := json.Unmarshal(hc.Env.Body, &req); err != nil {
			return daemon.Reply{OK: false, Error: err.Error()}
		}
		evPayload, _ := json.Marshal(map[string]any{"type": req.Type, "payload": req.Payload})
		seq, err := hc.Append(hc.Ctx, &event.Event{
			SubjectID: req.SubjectID,
			Origin:    event.OriginHuman,
			Type:      req.Type,
			Payload:   evPayload,
		})
		if err != nil {
			return daemon.Reply{OK: false, Error: err.Error()}
		}
		body, _ := json.Marshal(map[string]int64{"seq": seq})
		return daemon.Reply{OK: true, Body: body}
	})

	daemonCtx, cancelDaemon := context.WithCancel(context.Background())
	daemonDone := make(chan error, 1)
	go func() { daemonDone <- srv.Serve(daemonCtx) }()
	t.Cleanup(func() {
		cancelDaemon()
		select {
		case err := <-daemonDone:
			if err != nil {
				t.Errorf("daemon Serve: %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Error("daemon did not stop")
		}
	})

	// Wait for daemon socket to accept connections.
	probe, err := daemon.NewClient(spec)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = probe.Close() }()
	deadline := time.Now().Add(5 * time.Second)
	for {
		pCtx, pCancel := context.WithTimeout(context.Background(), 250*time.Millisecond)
		r, pErr := probe.Do(pCtx, daemon.Envelope{Op: daemon.OpStatus})
		pCancel()
		if pErr == nil && r.OK {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("daemon not ready: %v", pErr)
		}
		time.Sleep(15 * time.Millisecond)
	}

	var clientBuilds atomic.Int32
	newClient := func(context.Context) (*daemon.Client, error) {
		clientBuilds.Add(1)
		return daemon.NewClient(spec)
	}

	caller := NewDaemonCaller(CallerConfig{
		NewClient: newClient,
		Session:   ResolveSession(context.Background(), ""),
		Scope:     ResolveScope(""),
	})
	if caller.Session() != "bc-cursor-stdio-1" || caller.Scope() != "/workspace/demo" {
		t.Fatalf("resolved identity = (%q, %q), want (bc-cursor-stdio-1, /workspace/demo)", caller.Session(), caller.Scope())
	}

	appSink := delivery.NewCursorMcpAppSink(delivery.CursorMcpAppConfig{
		ResourceURIPrefix: "ui://cc-present/board/",
		ResourceName:      "Board",
		Interact: func(ctx context.Context, req delivery.AppInteraction) (delivery.AppInteractResult, error) {
			raw, _ := json.Marshal(req)
			reply, err := caller.Call(ctx, opInteract, raw)
			if err != nil {
				return delivery.AppInteractResult{}, err
			}
			if !reply.OK {
				return delivery.AppInteractResult{}, io.ErrUnexpectedEOF
			}
			var out struct {
				Seq int64 `json:"seq"`
			}
			_ = json.Unmarshal(reply.Body, &out)
			return delivery.AppInteractResult{OK: true, Seq: out.Seq, PrefillMessage: "submitted"}, nil
		},
	})

	startTool := caller.OpTool(OpToolSpec{
		Name:        "board_start",
		Description: "Start or resume the board",
		InputSchema: map[string]any{"type": "object"},
		Op:          opStart,
	})

	bridge, err := NewBridge(context.Background(), Config{
		Name:              "cc-present",
		Version:           "1.0.0",
		Paths:             appPaths,
		Caller:            caller,
		Tools:             []channel.Tool{startTool, appSink.StateTool("board_state"), appSink.InteractTool("board_interact")},
		ResourceTemplates: []channel.ResourceTemplate{appSink.ResourceTemplate()},
		ReadResource: appSink.ReadResource(func(_ context.Context, subjectID string) (string, error) {
			return "<html>" + subjectID + "</html>", nil
		}),
		Sink: appSink,
	})
	if err != nil {
		t.Fatalf("NewBridge: %v", err)
	}

	inR, inW := io.Pipe()
	out := &safeBuffer{}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- bridge.Serve(ctx, inR, out) }()

	send := func(line string) {
		t.Helper()
		if _, err := io.WriteString(inW, line+"\n"); err != nil {
			t.Fatal(err)
		}
	}
	waitReply := func(id int) map[string]any {
		t.Helper()
		dl := time.After(5 * time.Second)
		for {
			for _, line := range strings.Split(strings.TrimSpace(out.String()), "\n") {
				if line == "" {
					continue
				}
				var m map[string]any
				if err := json.Unmarshal([]byte(line), &m); err == nil {
					if rid, ok := m["id"].(float64); ok && int(rid) == id {
						return m
					}
				}
			}
			select {
			case <-dl:
				t.Fatalf("timed out waiting for reply id %d; out = %s", id, out.String())
			case <-time.After(15 * time.Millisecond):
			}
		}
	}

	// 1. initialize omits claude/channel and advertises resources.
	send(`{"jsonrpc":"2.0","id":1,"method":"initialize"}`)
	initCaps := waitReply(1)["result"].(map[string]any)["capabilities"].(map[string]any)
	if _, hasExp := initCaps["experimental"]; hasExp {
		t.Fatalf("mcpstdio must omit experimental.claude/channel: %+v", initCaps)
	}

	// 2. Call board_start via OpTool (no headersHelper!).
	send(`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"board_start","arguments":{}}}`)
	startRes := waitReply(2)["result"].(map[string]any)
	startText := startRes["content"].([]any)[0].(map[string]any)["text"].(string)
	var started struct {
		SubjectID string `json:"subject_id"`
	}
	if err := json.Unmarshal([]byte(startText), &started); err != nil || started.SubjectID == "" {
		t.Fatalf("board_start text = %q (err=%v)", startText, err)
	}
	sawMu.Lock()
	gotSession, gotScope := sawSession, sawScope
	sawMu.Unlock()
	if gotSession != "bc-cursor-stdio-1" || gotScope != "/workspace/demo" {
		t.Fatalf("daemon saw session=%q scope=%q, want bc-cursor-stdio-1 / /workspace/demo", gotSession, gotScope)
	}

	// 3. Call board_interact to append a submit event to the daemon's SQLite log.
	interactReq, _ := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      3,
		"method":  "tools/call",
		"params": map[string]any{
			"name": "board_interact",
			"arguments": map[string]any{
				"subject_id": started.SubjectID,
				"type":       "submit",
				"payload":    map[string]any{"verdict": "approve"},
			},
		},
	})
	send(string(interactReq))
	interactReply := waitReply(3)["result"].(map[string]any)
	if isErr, _ := interactReply["isError"].(bool); isErr {
		t.Fatalf("board_interact failed: %+v", interactReply)
	}

	// 4. Poll board_state until the SSE stream delivers the persisted event into CursorMcpAppSink.
	pollDeadline := time.Now().Add(5 * time.Second)
	var snap delivery.AppStateSnapshot
	for reqID := 10; ; reqID++ {
		pollReq, _ := json.Marshal(map[string]any{
			"jsonrpc": "2.0",
			"id":      reqID,
			"method":  "tools/call",
			"params": map[string]any{
				"name":      "board_state",
				"arguments": map[string]any{"subject_id": started.SubjectID, "since_seq": 0},
			},
		})
		send(string(pollReq))
		pollReply := waitReply(reqID)["result"].(map[string]any)
		pollText := pollReply["content"].([]any)[0].(map[string]any)["text"].(string)
		if err := json.Unmarshal([]byte(pollText), &snap); err == nil && len(snap.Events) > 0 {
			break
		}
		if time.Now().After(pollDeadline) {
			t.Fatalf("board_state never received SSE event; last snapshot = %+v", snap)
		}
		time.Sleep(25 * time.Millisecond)
	}
	if snap.Events[0].Type != "submit" || snap.ResourceURI != "ui://cc-present/board/"+started.SubjectID {
		t.Fatalf("board_state snapshot = %+v", snap)
	}

	// 5. Read the ui:// MCP App resource.
	readReq, _ := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      99,
		"method":  "resources/read",
		"params":  map[string]any{"uri": "ui://cc-present/board/" + started.SubjectID},
	})
	send(string(readReq))
	readContents := waitReply(99)["result"].(map[string]any)["contents"].([]any)
	if readContents[0].(map[string]any)["text"] != "<html>"+started.SubjectID+"</html>" {
		t.Fatalf("resources/read = %+v", readContents)
	}

	// Verify daemon client identity was built only once across tool calls and stream resolve.
	if got := clientBuilds.Load(); got != 1 {
		t.Fatalf("daemon client identity built %d times, want 1", got)
	}

	_ = inW.Close()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Bridge.Serve: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Bridge.Serve did not exit after stdin EOF")
	}
}
