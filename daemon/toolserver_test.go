package daemon_test

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io/fs"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/yasyf/cc-interact/channel"
	"github.com/yasyf/cc-interact/daemon"
	"github.com/yasyf/cc-interact/internal/testhome"
	"github.com/yasyf/cc-interact/toolserver"
	"github.com/yasyf/daemonkit"
	"github.com/yasyf/daemonkit/paths"
)

func shortTempDir(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", "cci-ts-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	resolved, err := filepath.EvalSymlinks(dir)
	if err != nil {
		t.Fatal(err)
	}
	return resolved
}

func sendJSONLine(t *testing.T, conn net.Conn, msg any) {
	t.Helper()
	raw, err := json.Marshal(msg)
	if err != nil {
		t.Fatalf("marshal frame: %v", err)
	}
	raw = append(raw, '\n')
	if err := conn.SetWriteDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatalf("set write deadline: %v", err)
	}
	if _, err := conn.Write(raw); err != nil {
		t.Fatalf("write frame: %v", err)
	}
}

func readJSONLine(t *testing.T, conn net.Conn, r *bufio.Reader) []byte {
	t.Helper()
	if err := conn.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatalf("set read deadline: %v", err)
	}
	line, err := r.ReadBytes('\n')
	if err != nil {
		t.Fatalf("read frame: %v", err)
	}
	return line
}

func waitForDaemonReady(t *testing.T, spec daemonkit.Daemon, serveDone <-chan struct{}, serveErr *error) {
	t.Helper()
	client, err := daemon.NewClient(spec)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer func() { _ = client.Close() }()
	deadline := time.Now().Add(5 * time.Second)
	for {
		select {
		case <-serveDone:
			t.Fatalf("daemon Serve exited early: %v", *serveErr)
		default:
		}
		probeCtx, probeCancel := context.WithTimeout(context.Background(), 250*time.Millisecond)
		reply, probeErr := client.Do(probeCtx, daemon.Envelope{Op: daemon.OpStatus, Scope: "/not/a/repo"})
		probeCancel()
		if probeErr == nil && reply.OK {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("daemon did not become ready: %v", probeErr)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestDaemonToolServerValidatesConfig(t *testing.T) {
	spec := daemon.Spec(daemonkit.Daemon{Label: "cci-ts-validate"})
	if _, err := daemon.New(daemon.Config{
		AppName:      "demo",
		Daemon:       spec,
		RuntimeBuild: "1.0.0",
		ToolServer:   &daemon.ToolServerConfig{},
	}); err == nil {
		t.Fatal("New accepted ToolServer without Tools")
	}
	if _, err := daemon.New(daemon.Config{
		Daemon:       spec,
		RuntimeBuild: "1.0.0",
		ToolServer: &daemon.ToolServerConfig{
			Tools: func(*daemon.Server) []channel.Tool { return nil },
		},
	}); err == nil {
		t.Fatal("New accepted ToolServer without Name or AppName")
	}
}

func TestDaemonToolServerListCallConcurrentCWDCancelAndChanged(t *testing.T) {
	home := shortTempDir(t)
	testhome.Set(t, home)

	toolsDir := filepath.Join(home, "tools")
	t.Setenv(toolserver.ToolsDirEnv, toolsDir)

	dirA := filepath.Join(home, "work-a")
	dirB := filepath.Join(home, "work-b")
	if err := os.MkdirAll(dirA, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(dirB, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dirA, "marker.txt"), []byte("alpha"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dirB, "marker.txt"), []byte("beta"), 0o600); err != nil {
		t.Fatal(err)
	}

	enteredBarrier := make(chan string, 2)
	releaseBarrier := make(chan struct{})
	blockStarted := make(chan struct{}, 1)
	var extraEnabled atomic.Bool

	spec := daemon.Spec(daemonkit.Daemon{Label: "cci-ts-e2e"})
	srv, err := daemon.New(daemon.Config{
		AppName:      "demo-tools",
		Paths:        paths.Paths{App: ".cc-interact-ts-test"},
		Daemon:       spec,
		RuntimeBuild: "1.2.3",
		ToolServer: &daemon.ToolServerConfig{
			Aliases:      []string{"demo"},
			Description:  "Demo tool daemon",
			Instructions: "Use demo tools.",
			Tools: func(s *daemon.Server) []channel.Tool {
				tools := []channel.Tool{
					{
						Name:        "read_rel",
						Description: "Read a file relative to context.cwd",
						InputSchema: map[string]any{
							"type": "object",
							"properties": map[string]any{
								"path":    map[string]any{"type": "string"},
								"barrier": map[string]any{"type": "boolean"},
							},
							"required": []string{"path"},
						},
						Annotations: map[string]any{"readOnlyHint": true},
						Handler: func(ctx context.Context, args json.RawMessage, progress func(string)) (string, bool) {
							callCtx, ok := toolserver.CallContextFrom(ctx)
							if !ok {
								return "missing tool call context", true
							}
							var in struct {
								Path    string `json:"path"`
								Barrier bool   `json:"barrier"`
							}
							if err := json.Unmarshal(args, &in); err != nil {
								return err.Error(), true
							}
							if in.Barrier {
								enteredBarrier <- callCtx.CWD
								select {
								case <-releaseBarrier:
								case <-ctx.Done():
									return "cancelled in barrier", true
								}
							} else {
								progress("checking daemon")
								reply := s.Dispatch(ctx, daemon.Envelope{
									Op:      daemon.OpStatus,
									Session: callCtx.SessionID,
									Scope:   callCtx.CWD,
								})
								if !reply.OK {
									return "dispatch failed: " + reply.Error, true
								}
								progress("reading file")
							}
							data, err := os.ReadFile(callCtx.ResolvePath(in.Path))
							if err != nil {
								return err.Error(), true
							}
							return string(data), false
						},
					},
					{
						Name:        "wait_cancel",
						Description: "Block until cancelled",
						InputSchema: map[string]any{"type": "object"},
						Handler: func(ctx context.Context, _ json.RawMessage, _ func(string)) (string, bool) {
							select {
							case blockStarted <- struct{}{}:
							default:
							}
							<-ctx.Done()
							return "done", true
						},
					},
				}
				if extraEnabled.Load() {
					tools = append(tools, channel.Tool{
						Name:        "extra_tool",
						Description: "Added dynamically",
						InputSchema: map[string]any{"type": "object"},
						Handler: func(context.Context, json.RawMessage, func(string)) (string, bool) {
							return "extra", false
						},
					})
				}
				return tools
			},
		},
	})
	if err != nil {
		t.Fatalf("daemon.New: %v", err)
	}

	serveCtx, stopServe := context.WithCancel(context.Background())
	var serveErr error
	serveDone := make(chan struct{})
	go func() {
		serveErr = srv.Serve(serveCtx)
		close(serveDone)
	}()
	t.Cleanup(func() {
		stopServe()
		select {
		case <-serveDone:
		case <-time.After(5 * time.Second):
			t.Error("daemon Serve did not exit on cleanup")
		}
	})

	waitForDaemonReady(t, spec, serveDone, &serveErr)

	wantSock := filepath.Join(toolsDir, "demo-tools.sock")
	if got := srv.ToolSocketPath(); got != wantSock {
		t.Fatalf("ToolSocketPath = %q, want %q", got, wantSock)
	}
	dirInfo, err := os.Stat(toolsDir)
	if err != nil {
		t.Fatalf("stat tools dir: %v", err)
	}
	if perm := dirInfo.Mode().Perm(); perm != 0o700 {
		t.Fatalf("tools dir mode = %o, want 0700", perm)
	}
	sockInfo, err := os.Lstat(wantSock)
	if err != nil {
		t.Fatalf("lstat socket: %v", err)
	}
	if perm := sockInfo.Mode().Perm(); perm != 0o600 {
		t.Fatalf("socket mode = %o, want 0600", perm)
	}

	conn, err := net.DialTimeout("unix", wantSock, 2*time.Second)
	if err != nil {
		t.Fatalf("dial tool socket: %v", err)
	}
	defer func() { _ = conn.Close() }()
	reader := bufio.NewReader(conn)

	sendJSONLine(t, conn, toolserver.HelloRequest{
		V:    1,
		Type: "hello",
		ID:   "h-1",
		MinV: 1,
		MaxV: 1,
		Client: toolserver.HelloClient{
			Name:    "test-client",
			Version: "0.1.0",
			Harness: "pi",
			PID:     os.Getpid(),
		},
		Capabilities: []string{"streaming", "cancel", "structured_content", "tools_changed"},
	})
	var helloResp toolserver.HelloResponse
	if err := json.Unmarshal(readJSONLine(t, conn, reader), &helloResp); err != nil {
		t.Fatalf("decode hello.ok: %v", err)
	}
	if helloResp.Type != "hello.ok" || helloResp.ID != "h-1" || helloResp.SelectedV != 1 {
		t.Fatalf("unexpected hello.ok: %+v", helloResp)
	}
	if helloResp.Server.Name != "demo-tools" || helloResp.Server.Version != "1.2.3" || helloResp.Server.Role != "tool_daemon" {
		t.Fatalf("unexpected server info: %+v", helloResp.Server)
	}
	if !slices.Contains(helloResp.Capabilities, "streaming") || !slices.Contains(helloResp.Capabilities, "cancel") || !slices.Contains(helloResp.Capabilities, "tools_changed") {
		t.Fatalf("missing expected capabilities: %v", helloResp.Capabilities)
	}

	sendJSONLine(t, conn, toolserver.HealthPingRequest{V: 1, Type: "health.ping", ID: "p-1"})
	var pingResp toolserver.HealthOKResponse
	if err := json.Unmarshal(readJSONLine(t, conn, reader), &pingResp); err != nil {
		t.Fatalf("decode health.ok: %v", err)
	}
	if pingResp.Type != "health.ok" || !pingResp.OK || pingResp.PID != os.Getpid() {
		t.Fatalf("unexpected health.ok: %+v", pingResp)
	}

	sendJSONLine(t, conn, toolserver.ToolsListRequest{V: 1, Type: "tools.list", ID: "l-1"})
	var listResp toolserver.ToolsListResponse
	if err := json.Unmarshal(readJSONLine(t, conn, reader), &listResp); err != nil {
		t.Fatalf("decode tools.list.ok: %v", err)
	}
	if listResp.Type != "tools.list.ok" || listResp.Namespace.Name != "demo-tools" {
		t.Fatalf("unexpected tools.list.ok: %+v", listResp)
	}
	if len(listResp.Tools) != 2 || listResp.Tools[0].Name != "read_rel" || listResp.Tools[1].Name != "wait_cancel" {
		t.Fatalf("unexpected listed tools: %+v", listResp.Tools)
	}
	if listResp.Tools[0].Annotations == nil || listResp.Tools[0].Annotations.ReadOnly == nil || !*listResp.Tools[0].Annotations.ReadOnly {
		t.Fatalf("expected readOnlyHint mapped to annotations.read_only=true, got %+v", listResp.Tools[0].Annotations)
	}

	sendJSONLine(t, conn, toolserver.ToolsCallRequest{
		V:         1,
		Type:      "tools.call",
		ID:        "c-nocwd",
		Name:      "read_rel",
		Arguments: json.RawMessage(`{"path":"marker.txt"}`),
		Context: toolserver.ToolCallContext{
			Harness:   "pi",
			SessionID: "sess-1",
		},
	})
	var errResp toolserver.ErrorMessage
	if err := json.Unmarshal(readJSONLine(t, conn, reader), &errResp); err != nil {
		t.Fatalf("decode error response: %v", err)
	}
	if errResp.Type != "error" || errResp.ID != "c-nocwd" || errResp.Code != "invalid_request" {
		t.Fatalf("expected invalid_request for missing cwd, got %+v", errResp)
	}

	sendJSONLine(t, conn, toolserver.ToolsCallRequest{
		V:         1,
		Type:      "tools.call",
		ID:        "c-progress",
		Name:      "read_rel",
		Arguments: json.RawMessage(`{"path":"marker.txt"}`),
		Context: toolserver.ToolCallContext{
			Harness:   "pi",
			SessionID: "sess-1",
			CWD:       dirA,
		},
	})
	var progressMsgs []toolserver.ToolsProgressMessage
	var callResult toolserver.ToolsResultMessage
	for {
		raw := readJSONLine(t, conn, reader)
		var env toolserver.Envelope
		if err := json.Unmarshal(raw, &env); err != nil {
			t.Fatalf("decode envelope: %v", err)
		}
		if env.Type == "tools.progress" {
			var pm toolserver.ToolsProgressMessage
			if err := json.Unmarshal(raw, &pm); err != nil {
				t.Fatalf("decode progress: %v", err)
			}
			progressMsgs = append(progressMsgs, pm)
			continue
		}
		if err := json.Unmarshal(raw, &callResult); err != nil {
			t.Fatalf("decode result: %v", err)
		}
		break
	}
	if len(progressMsgs) != 2 || progressMsgs[0].Seq != 1 || progressMsgs[0].Message != "checking daemon" || progressMsgs[1].Seq != 2 || progressMsgs[1].Message != "reading file" {
		t.Fatalf("unexpected progress sequence: %+v", progressMsgs)
	}
	if callResult.Type != "tools.result" || callResult.IsError || len(callResult.Content) != 1 || callResult.Content[0].Text != "alpha" {
		t.Fatalf("unexpected call result: %+v", callResult)
	}

	sendJSONLine(t, conn, toolserver.ToolsCallRequest{
		V:         1,
		Type:      "tools.call",
		ID:        "c-a",
		Name:      "read_rel",
		Arguments: json.RawMessage(`{"path":"marker.txt","barrier":true}`),
		Context: toolserver.ToolCallContext{
			Harness:   "pi",
			SessionID: "sess-a",
			CWD:       dirA,
		},
	})
	sendJSONLine(t, conn, toolserver.ToolsCallRequest{
		V:         1,
		Type:      "tools.call",
		ID:        "c-b",
		Name:      "read_rel",
		Arguments: json.RawMessage(`{"path":"marker.txt","barrier":true}`),
		Context: toolserver.ToolCallContext{
			Harness:   "pi",
			SessionID: "sess-b",
			CWD:       dirB,
		},
	})
	for range 2 {
		select {
		case <-enteredBarrier:
		case <-time.After(5 * time.Second):
			t.Fatal("two concurrent calls did not both reach the barrier")
		}
	}
	close(releaseBarrier)

	concurrentResults := make(map[string]toolserver.ToolsResultMessage, 2)
	for range 2 {
		var res toolserver.ToolsResultMessage
		if err := json.Unmarshal(readJSONLine(t, conn, reader), &res); err != nil {
			t.Fatalf("decode concurrent result: %v", err)
		}
		concurrentResults[res.ID] = res
	}
	if resA := concurrentResults["c-a"]; resA.IsError || len(resA.Content) != 1 || resA.Content[0].Text != "alpha" {
		t.Fatalf("unexpected result for c-a: %+v", resA)
	}
	if resB := concurrentResults["c-b"]; resB.IsError || len(resB.Content) != 1 || resB.Content[0].Text != "beta" {
		t.Fatalf("unexpected result for c-b: %+v", resB)
	}

	sendJSONLine(t, conn, toolserver.ToolsCallRequest{
		V:         1,
		Type:      "tools.call",
		ID:        "c-cancel",
		Name:      "wait_cancel",
		Arguments: json.RawMessage(`{}`),
		Context: toolserver.ToolCallContext{
			Harness:   "pi",
			SessionID: "sess-cancel",
			CWD:       dirA,
		},
	})
	select {
	case <-blockStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("wait_cancel handler did not start")
	}
	sendJSONLine(t, conn, toolserver.ToolsCancelMessage{
		V:        1,
		Type:     "tools.cancel",
		TargetID: "c-unknown",
	})
	sendJSONLine(t, conn, toolserver.ToolsCancelMessage{
		V:        1,
		Type:     "tools.cancel",
		TargetID: "c-cancel",
		Reason:   "stop_now",
	})
	var cancelResult toolserver.ToolsResultMessage
	if err := json.Unmarshal(readJSONLine(t, conn, reader), &cancelResult); err != nil {
		t.Fatalf("decode cancel result: %v", err)
	}
	if cancelResult.Type != "tools.result" || cancelResult.ID != "c-cancel" || !cancelResult.IsError || cancelResult.Error == nil || cancelResult.Error.Code != "cancelled" {
		t.Fatalf("expected cancelled result, got %+v", cancelResult)
	}
	if !strings.Contains(cancelResult.Error.Message, "stop_now") {
		t.Fatalf("expected cancel reason in error message, got %q", cancelResult.Error.Message)
	}

	extraEnabled.Store(true)
	srv.NotifyToolsChanged("added extra")
	var changedMsg toolserver.ToolsChangedMessage
	if err := json.Unmarshal(readJSONLine(t, conn, reader), &changedMsg); err != nil {
		t.Fatalf("decode tools.changed: %v", err)
	}
	if changedMsg.Type != "tools.changed" || changedMsg.Reason != "added extra" {
		t.Fatalf("unexpected tools.changed: %+v", changedMsg)
	}

	sendJSONLine(t, conn, toolserver.ToolsListRequest{V: 1, Type: "tools.list", ID: "l-2"})
	var listResp2 toolserver.ToolsListResponse
	if err := json.Unmarshal(readJSONLine(t, conn, reader), &listResp2); err != nil {
		t.Fatalf("decode refreshed tools.list.ok: %v", err)
	}
	if len(listResp2.Tools) != 3 || listResp2.Tools[2].Name != "extra_tool" {
		t.Fatalf("expected extra_tool after NotifyToolsChanged, got %+v", listResp2.Tools)
	}

	_ = conn.Close()
	stopServe()
	select {
	case <-serveDone:
		if serveErr != nil {
			t.Fatalf("daemon Serve returned error: %v", serveErr)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("daemon Serve did not exit after cancel")
	}
	if _, err := os.Lstat(wantSock); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("socket still exists after shutdown: err=%v", err)
	}
}
