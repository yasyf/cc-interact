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
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/spf13/cobra"

	"github.com/yasyf/cc-interact/channel"
	"github.com/yasyf/cc-interact/daemon"
	"github.com/yasyf/cc-interact/delivery"
	"github.com/yasyf/cc-interact/internal/testhome"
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
