package cmd

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/spf13/cobra"

	"github.com/yasyf/cc-interact/channel"
	"github.com/yasyf/cc-interact/daemon"
	"github.com/yasyf/cc-interact/delivery"
	"github.com/yasyf/cc-interact/internal/testhome"
	"github.com/yasyf/cc-interact/procs"
)

func TestChannelCmdRoutesV1DeliverSocket(t *testing.T) {
	testhome.Isolate(t)
	sessionsDir := t.TempDir()
	t.Setenv(delivery.AgentCoreSessionsDirEnv, sessionsDir)
	t.Setenv(delivery.PiSessionEnv, "pi-cmd-1")

	sockDir, err := os.MkdirTemp("", "ac-cmd-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(sockDir) })
	sock := filepath.Join(sockDir, "del.sock")

	ln, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })

	delivered := make(chan delivery.MessageDeliver, 1)
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer func() { _ = c.Close() }()
				r := bufio.NewReader(c)
				line, err := r.ReadBytes('\n')
				if err != nil {
					return
				}
				var req delivery.MessageDeliver
				if err := json.Unmarshal(bytes.TrimSpace(line), &req); err != nil {
					return
				}
				ack, _ := json.Marshal(delivery.MessageAck{
					V:            1,
					Type:         "message.ack",
					ID:           req.ID,
					OK:           true,
					DeliveredAs:  delivery.DeliverFollowUp,
					Idle:         true,
					SessionID:    req.SessionID,
					ReceivedAtMs: time.Now().UnixMilli(),
				})
				_, _ = c.Write(append(ack, '\n'))
				select {
				case delivered <- req:
				default:
				}
			}(conn)
		}
	}()

	regBytes, err := json.Marshal(delivery.SessionEntry{
		V:             1,
		ID:            "pi-cmd-1",
		Harness:       "pi",
		PID:           os.Getpid(),
		Cwd:           "/repo",
		DeliverSocket: &sock,
		StartedAt:     time.Now().UTC().Format(time.RFC3339Nano),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(sessionsDir, "pi-cmd-1.json"), regBytes, 0o600); err != nil {
		t.Fatal(err)
	}

	sse := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, "id: 1\ndata: {\"type\":\"feedback.created\",\"text\":\"ship it\"}\n\n")
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}
		<-r.Context().Done()
	}))
	t.Cleanup(sse.Close)

	socket, _ := fakeDaemon(t, func(daemon.Envelope) daemon.Reply {
		return daemon.Reply{OK: true, SubjectID: "sub-v1", HTTPPort: mustPort(t, sse)}
	})
	d := testDeps(socket)
	d.ClaudePID = os.Getpid
	d.WindowAlive = nil

	root := &cobra.Command{Use: "cc-present"}
	chCmd := ChannelCmd(d)
	root.AddCommand(chCmd)
	root.SetArgs([]string{"channel", "--no-tools"})
	inR, inW := io.Pipe()
	root.SetIn(inR)
	root.SetOut(&bytes.Buffer{})
	root.SetErr(&bytes.Buffer{})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- root.ExecuteContext(ctx) }()

	select {
	case req := <-delivered:
		if req.Source != "cc-present" || req.SubjectID != "sub-v1" || req.EventType != "feedback.created" || req.SessionID != "pi-cmd-1" {
			t.Fatalf("unexpected delivery frame: %+v", req)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for v1 delivery frame")
	}

	_ = inW.Close()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("channel --no-tools returned %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("channel --no-tools did not exit after stdin EOF")
	}
}

func TestChannelCmdKeepsClaudeMCPPathWhenDeliverSocketNull(t *testing.T) {
	testhome.Isolate(t)
	sessionsDir := t.TempDir()
	t.Setenv(delivery.AgentCoreSessionsDirEnv, sessionsDir)
	t.Setenv(delivery.PiSessionEnv, "")
	t.Setenv(delivery.PiCodingAgentEnv, "")
	t.Setenv(delivery.PiProjectDirEnv, "")
	t.Setenv("CLAUDE_CODE_SESSION_ID", "cc-mcp-1")

	regBytes, err := json.Marshal(delivery.SessionEntry{
		V:         1,
		ID:        "cc-mcp-1",
		Harness:   "claude-code",
		PID:       os.Getpid(),
		Cwd:       "/repo",
		StartedAt: time.Now().UTC().Format(time.RFC3339Nano),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(sessionsDir, "cc-mcp-1.json"), regBytes, 0o600); err != nil {
		t.Fatal(err)
	}

	sse := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, "id: 1\ndata: {\"type\":\"decision.created\",\"id\":\"d1\"}\n\n")
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}
		<-r.Context().Done()
	}))
	t.Cleanup(sse.Close)

	socket, _ := fakeDaemon(t, func(daemon.Envelope) daemon.Reply {
		return daemon.Reply{OK: true, SubjectID: "sub-cc", HTTPPort: mustPort(t, sse)}
	})
	d := testDeps(socket)
	d.WindowAlive = func(int) bool { return true }
	d.ChannelTools = func(context.Context, string, string) ([]channel.Tool, string, string, error) {
		return []channel.Tool{{Name: "noop", InputSchema: map[string]any{}}}, "notifications/claude/channel", "", nil
	}

	inR, inW := io.Pipe()
	out := &safeBuffer{}
	c := ChannelCmd(d)
	c.SetIn(inR)
	c.SetOut(out)
	c.SetErr(&bytes.Buffer{})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- c.ExecuteContext(ctx) }()

	if _, err := io.WriteString(inW, `{"jsonrpc":"2.0","id":1,"method":"ping"}`+"\n"); err != nil {
		t.Fatal(err)
	}

	deadline := time.After(5 * time.Second)
	for !strings.Contains(out.String(), "notifications/claude/channel") || !strings.Contains(out.String(), "decision.created") {
		select {
		case <-deadline:
			t.Fatalf("Claude MCP notification not emitted; stdout = %q", out.String())
		case <-time.After(10 * time.Millisecond):
		}
	}
	_ = inW.Close()
	<-done
}

func TestResolveWindowChoosesLivenessFromProcessOwner(t *testing.T) {
	t.Setenv(delivery.PiCodingAgentEnv, "/Users/dev/.pi/agent")
	t.Setenv(delivery.PiSessionEnv, "pi-inherited")

	var claudeCalled, piCalled atomic.Int32
	claudeAlive := func(pid int) bool {
		claudeCalled.Add(1)
		return pid == 4242
	}
	piAlive := func(pid int) bool {
		piCalled.Add(1)
		return pid == 7777
	}

	dClaude := Deps{
		ClaudePID:   func() int { return 4242 },
		WindowAlive: claudeAlive,
	}
	pid, alive := dClaude.resolveWindow(func() procs.Window {
		return procs.Window{PID: 4242, Harness: procs.HarnessClaude}
	}, piAlive)
	if pid != 4242 {
		t.Fatalf("claude owner pid = %d, want 4242", pid)
	}
	if alive == nil || !alive(pid) || claudeCalled.Load() != 1 || piCalled.Load() != 0 {
		t.Fatalf("claude owner invoked wrong liveness predicate: claude=%d pi=%d", claudeCalled.Load(), piCalled.Load())
	}

	dPi := Deps{
		ClaudePID:   func() int { return 0 },
		WindowAlive: claudeAlive,
	}
	pid, alive = dPi.resolveWindow(func() procs.Window {
		return procs.Window{PID: 7777, Harness: procs.HarnessPi}
	}, piAlive)
	if pid != 7777 {
		t.Fatalf("pi owner pid = %d, want 7777", pid)
	}
	if alive == nil || !alive(pid) || piCalled.Load() != 1 || claudeCalled.Load() != 1 {
		t.Fatalf("pi owner invoked wrong liveness predicate: claude=%d pi=%d", claudeCalled.Load(), piCalled.Load())
	}
}

func TestChannelCmdStaysLiveWithPiCodingAgentDir(t *testing.T) {
	testhome.Isolate(t)
	sessionsDir := t.TempDir()
	t.Setenv(delivery.AgentCoreSessionsDirEnv, sessionsDir)
	t.Setenv(delivery.PiSessionEnv, "")
	t.Setenv(delivery.PiProjectDirEnv, "")
	t.Setenv(delivery.PiCodingAgentEnv, "/Users/dev/.pi/agent")
	t.Setenv("CLAUDE_CODE_SESSION_ID", "cc-env-1")

	sse := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, "id: 1\ndata: {\"type\":\"decision.created\",\"id\":\"d1\"}\n\n")
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}
		<-r.Context().Done()
	}))
	t.Cleanup(sse.Close)

	socket, _ := fakeDaemon(t, func(daemon.Envelope) daemon.Reply {
		return daemon.Reply{OK: true, SubjectID: "sub-cc", HTTPPort: mustPort(t, sse)}
	})
	d := testDeps(socket)
	d.ClaudePID = os.Getpid
	d.WindowAlive = func(pid int) bool { return pid == os.Getpid() }
	d.ChannelTools = func(context.Context, string, string) ([]channel.Tool, string, string, error) {
		return []channel.Tool{{Name: "noop", InputSchema: map[string]any{}}}, "notifications/claude/channel", "", nil
	}

	inR, inW := io.Pipe()
	out := &safeBuffer{}
	c := ChannelCmd(d)
	c.SetIn(inR)
	c.SetOut(out)
	c.SetErr(&bytes.Buffer{})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- c.ExecuteContext(ctx) }()

	if _, err := io.WriteString(inW, `{"jsonrpc":"2.0","id":1,"method":"ping"}`+"\n"); err != nil {
		t.Fatal(err)
	}

	deadline := time.After(5 * time.Second)
	for !strings.Contains(out.String(), "notifications/claude/channel") || !strings.Contains(out.String(), "decision.created") {
		select {
		case <-deadline:
			t.Fatalf("Claude stream exited or dropped event with PI_CODING_AGENT_DIR set; stdout = %q", out.String())
		case <-time.After(10 * time.Millisecond):
		}
	}
	_ = inW.Close()
	<-done
}

func TestChannelCmdIgnoresStaleOrForeignPiSessionID(t *testing.T) {
	deadCmd := exec.Command("true")
	if err := deadCmd.Run(); err != nil {
		t.Fatal(err)
	}
	deadPID := deadCmd.Process.Pid
	myStart, err := procs.StartTime(os.Getpid())
	if err != nil {
		t.Fatal(err)
	}

	tests := []struct {
		name         string
		entryPID     int
		entryStarted int64
		windowPID    int
	}{
		{
			name:         "dead pi pid",
			entryPID:     deadPID,
			entryStarted: myStart,
			windowPID:    os.Getpid(),
		},
		{
			name:         "reused pid wrong start time",
			entryPID:     os.Getpid(),
			entryStarted: myStart - 60_000,
			windowPID:    os.Getpid(),
		},
		{
			name:         "live pi owned by another window",
			entryPID:     os.Getpid(),
			entryStarted: myStart,
			windowPID:    testClaudePID,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			testhome.Isolate(t)
			sessionsDir := t.TempDir()
			t.Setenv(delivery.AgentCoreSessionsDirEnv, sessionsDir)
			t.Setenv(delivery.PiSessionEnv, "pi-stale-1")
			t.Setenv(delivery.PiCodingAgentEnv, "")
			t.Setenv(delivery.PiProjectDirEnv, "")
			t.Setenv("CLAUDE_CODE_SESSION_ID", "cc-live-1")

			sockDir, err := os.MkdirTemp("", "ac-hijack-")
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = os.RemoveAll(sockDir) })
			sock := filepath.Join(sockDir, "del.sock")
			ln, err := net.Listen("unix", sock)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = ln.Close() })
			var hijacked atomic.Bool
			go func() {
				conn, err := ln.Accept()
				if err != nil {
					return
				}
				hijacked.Store(true)
				_ = conn.Close()
			}()

			regBytes, err := json.Marshal(delivery.SessionEntry{
				V:             1,
				ID:            "pi-stale-1",
				Harness:       "pi",
				PID:           tt.entryPID,
				PIDStartedMs:  tt.entryStarted,
				Cwd:           "/repo",
				DeliverSocket: &sock,
				StartedAt:     time.Now().UTC().Format(time.RFC3339Nano),
			})
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(sessionsDir, "pi-stale-1.json"), regBytes, 0o600); err != nil {
				t.Fatal(err)
			}

			sse := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "text/event-stream")
				fmt.Fprint(w, "id: 1\ndata: {\"type\":\"decision.created\",\"id\":\"d1\"}\n\n")
				if f, ok := w.(http.Flusher); ok {
					f.Flush()
				}
				<-r.Context().Done()
			}))
			t.Cleanup(sse.Close)

			var resolvedSession atomic.Value
			socket, _ := fakeDaemon(t, func(env daemon.Envelope) daemon.Reply {
				if env.Session != "" {
					resolvedSession.Store(env.Session)
				}
				return daemon.Reply{OK: true, SubjectID: "sub-cc", HTTPPort: mustPort(t, sse)}
			})
			d := testDeps(socket)
			d.ClaudePID = func() int { return tt.windowPID }
			d.WindowAlive = func(int) bool { return true }
			d.ChannelTools = func(_ context.Context, sess, _ string) ([]channel.Tool, string, string, error) {
				if sess != "cc-live-1" {
					t.Errorf("ChannelTools session = %q, want cc-live-1", sess)
				}
				return []channel.Tool{{Name: "noop", InputSchema: map[string]any{}}}, "notifications/claude/channel", "", nil
			}

			inR, inW := io.Pipe()
			out := &safeBuffer{}
			c := ChannelCmd(d)
			c.SetIn(inR)
			c.SetOut(out)
			c.SetErr(&bytes.Buffer{})

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			done := make(chan error, 1)
			go func() { done <- c.ExecuteContext(ctx) }()

			if _, err := io.WriteString(inW, `{"jsonrpc":"2.0","id":1,"method":"ping"}`+"\n"); err != nil {
				t.Fatal(err)
			}

			deadline := time.After(5 * time.Second)
			for !strings.Contains(out.String(), "notifications/claude/channel") || !strings.Contains(out.String(), "decision.created") {
				select {
				case <-deadline:
					t.Fatalf("Claude MCP delivery hijacked or failed; stdout = %q", out.String())
				case <-time.After(10 * time.Millisecond):
				}
			}
			_ = inW.Close()
			<-done

			if hijacked.Load() {
				t.Fatal("stale or foreign pi deliver_socket was dialed")
			}
			if got, _ := resolvedSession.Load().(string); got != "cc-live-1" {
				t.Fatalf("daemon resolved session = %q, want cc-live-1", got)
			}
		})
	}
}
