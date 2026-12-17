package delivery

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/yasyf/cc-interact/consume"
	"github.com/yasyf/cc-interact/event"
	"github.com/yasyf/cc-interact/internal/statepath"
	"github.com/yasyf/cc-interact/internal/testhome"
	"github.com/yasyf/daemonkit/paths"
)

func tempSocketPath(t *testing.T, name string) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "ac-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	p := filepath.Join(dir, name)
	if len(p) > MaxSocketPathBytes {
		t.Fatalf("test socket path %q is %d bytes (> %d)", p, len(p), MaxSocketPathBytes)
	}
	return p
}

func startMockDeliveryServer(t *testing.T, sock string, handle func(raw []byte) []byte) {
	t.Helper()
	ln, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer func() { _ = c.Close() }()
				r := bufio.NewReader(c)
				line, err := readNDJSONFrame(r, MaxDeliverFrameBytes)
				if err != nil {
					return
				}
				resp := handle(line)
				if resp != nil {
					_, _ = c.Write(resp)
				}
			}(conn)
		}
	}()
}

func writeRegistryFile(t *testing.T, dir string, entry SessionEntry) {
	t.Helper()
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(entry)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, SanitizeSessionID(entry.ID)+".json")
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestLookupSessionAndSanitize(t *testing.T) {
	dir := t.TempDir()
	t.Setenv(AgentCoreSessionsDirEnv, dir)

	if got := SanitizeSessionID("a/b:c d"); got != "a_b_c_d" {
		t.Fatalf("SanitizeSessionID = %q", got)
	}
	if got := SanitizeSessionID(".."); got != "_" {
		t.Fatalf("SanitizeSessionID(..) = %q", got)
	}

	if _, ok, err := LookupSession("", "missing"); err != nil || ok {
		t.Fatalf("LookupSession(missing) = %v, %v", ok, err)
	}

	sock := "/tmp/pi-1.sock"
	writeRegistryFile(t, dir, SessionEntry{
		V:             1,
		ID:            "sess-1",
		Harness:       "pi",
		PID:           os.Getpid(),
		Cwd:           "/repo",
		DeliverSocket: &sock,
		StartedAt:     time.Now().UTC().Format(time.RFC3339Nano),
	})

	entry, ok, err := LookupSession("", "sess-1")
	if err != nil || !ok {
		t.Fatalf("LookupSession(sess-1) = %+v, %v, %v", entry, ok, err)
	}
	if entry.DeliverSocketPath() != sock || entry.Harness != "pi" {
		t.Fatalf("unexpected entry: %+v", entry)
	}

	writeRegistryFile(t, dir, SessionEntry{
		V:         1,
		ID:        "cc-1",
		Harness:   "claude-code",
		PID:       os.Getpid(),
		Cwd:       "/repo",
		StartedAt: time.Now().UTC().Format(time.RFC3339Nano),
	})
	ccEntry, ok, err := LookupSession("", "cc-1")
	if err != nil || !ok || ccEntry.DeliverSocketPath() != "" {
		t.Fatalf("LookupSession(cc-1) = %+v, %v, %v", ccEntry, ok, err)
	}
}

func TestAgentCoreSinkDeliverAndAckValidation(t *testing.T) {
	dir := t.TempDir()
	sock := tempSocketPath(t, "del.sock")
	sessionID := "pi-sess-42"

	writeRegistryFile(t, dir, SessionEntry{
		V:             1,
		ID:            sessionID,
		Harness:       "pi",
		PID:           os.Getpid(),
		Cwd:           "/repo",
		DeliverSocket: &sock,
		StartedAt:     time.Now().UTC().Format(time.RFC3339Nano),
	})

	var mode atomic.Int32
	var gotReq MessageDeliver
	var mu sync.Mutex
	startMockDeliveryServer(t, sock, func(raw []byte) []byte {
		var req MessageDeliver
		if err := json.Unmarshal(raw, &req); err != nil {
			t.Errorf("unmarshal request: %v", err)
			return nil
		}
		mu.Lock()
		gotReq = req
		mu.Unlock()
		switch mode.Load() {
		case 0:
			resp, _ := json.Marshal(MessageAck{
				V:            1,
				Type:         "message.ack",
				ID:           req.ID,
				OK:           true,
				DeliveredAs:  DeliverFollowUp,
				Idle:         true,
				SessionID:    sessionID,
				ReceivedAtMs: time.Now().UnixMilli(),
			})
			return append(resp, '\n')
		case 1:
			resp, _ := json.Marshal(ProtocolError{
				V:         1,
				Type:      "error",
				ID:        req.ID,
				Code:      "session_mismatch",
				Message:   "wrong session",
				Retryable: false,
			})
			return append(resp, '\n')
		case 2:
			resp, _ := json.Marshal(MessageAck{
				V:            1,
				Type:         "message.ack",
				ID:           "wrong-id",
				OK:           true,
				DeliveredAs:  DeliverSteer,
				Idle:         false,
				SessionID:    sessionID,
				ReceivedAtMs: time.Now().UnixMilli(),
			})
			return append(resp, '\n')
		default:
			return []byte(`{"v":1,"type":"message.ack","id":"` + req.ID + `","ok":false,"delivered_as":"steer","idle":false,"session_id":"` + sessionID + `","received_at_ms":1}` + "\n")
		}
	})

	sink, err := NewAgentCoreSink(AgentCoreConfig{
		Source:      "cc-present",
		SessionID:   sessionID,
		SessionsDir: dir,
	})
	if err != nil {
		t.Fatal(err)
	}

	ev := Event{
		Seq:       7,
		SubjectID: "sub-9",
		Type:      "decision.created",
		Data:      `{"type":"decision.created","decision":"approve"}`,
	}
	if err := sink.Deliver(context.Background(), ev); err != nil {
		t.Fatalf("Deliver() err = %v", err)
	}
	mu.Lock()
	if gotReq.V != 1 || gotReq.Type != "message.deliver" || gotReq.Source != "cc-present" ||
		gotReq.SubjectID != "sub-9" || gotReq.Seq == nil || *gotReq.Seq != 7 ||
		gotReq.EventType != "decision.created" || gotReq.SessionID != sessionID ||
		gotReq.DeliverAs != DeliverAuto || gotReq.Meta["type"] != "decision.created" ||
		gotReq.Content != ev.Data {
		t.Fatalf("unexpected wire request: %+v", gotReq)
	}
	mu.Unlock()

	mode.Store(1)
	err = sink.Deliver(context.Background(), ev)
	var pe *ProtocolError
	if !errors.As(err, &pe) || pe.Code != "session_mismatch" {
		t.Fatalf("expected ProtocolError session_mismatch, got %v", err)
	}

	mode.Store(2)
	if err := sink.Deliver(context.Background(), ev); err == nil {
		t.Fatal("expected error for mismatched ack id")
	}

	mode.Store(3)
	if err := sink.Deliver(context.Background(), ev); err == nil {
		t.Fatal("expected error for ok=false ack")
	}
}

func TestHealthPingSocket(t *testing.T) {
	sock := tempSocketPath(t, "ping.sock")
	idle := true
	startMockDeliveryServer(t, sock, func(raw []byte) []byte {
		var req HealthPing
		if err := json.Unmarshal(raw, &req); err != nil {
			return nil
		}
		resp, _ := json.Marshal(HealthOK{
			V:         1,
			Type:      "health.ok",
			ID:        req.ID,
			OK:        true,
			PID:       os.Getpid(),
			SessionID: "pi-health-1",
			Harness:   "pi",
			Idle:      &idle,
			UptimeMs:  42,
		})
		return append(resp, '\n')
	})

	got, err := HealthPingSocket(context.Background(), sock)
	if err != nil {
		t.Fatalf("HealthPingSocket: %v", err)
	}
	if !got.OK || got.SessionID != "pi-health-1" || got.Harness != "pi" || got.Idle == nil || !*got.Idle {
		t.Fatalf("unexpected health.ok: %+v", got)
	}
}

func TestAgentCoreSinkAdvancesCursorOnlyOnAck(t *testing.T) {
	testhome.Isolate(t)
	sessionsDir := t.TempDir()
	sock := tempSocketPath(t, "cursor.sock")
	sessionID := "pi-cursor-1"

	writeRegistryFile(t, sessionsDir, SessionEntry{
		V:             1,
		ID:            sessionID,
		Harness:       "pi",
		PID:           os.Getpid(),
		Cwd:           "/repo",
		DeliverSocket: &sock,
		StartedAt:     time.Now().UTC().Format(time.RFC3339Nano),
	})

	p := paths.Paths{App: ".cc-test"}
	cursorPath := statepath.Cursor(p, "sub-1", "channel")

	var firstSeqAttempts atomic.Int32
	var ackedSeqs []int64
	var mu sync.Mutex
	allAcked := make(chan struct{})

	startMockDeliveryServer(t, sock, func(raw []byte) []byte {
		var req MessageDeliver
		if err := json.Unmarshal(raw, &req); err != nil {
			return nil
		}
		if req.Seq != nil && *req.Seq == 1 && firstSeqAttempts.Add(1) == 1 {
			resp, _ := json.Marshal(ProtocolError{
				V:         1,
				Type:      "error",
				ID:        req.ID,
				Code:      "delivery_failed",
				Message:   "transient failure",
				Retryable: true,
			})
			return append(resp, '\n')
		}
		mu.Lock()
		if req.Seq != nil {
			ackedSeqs = append(ackedSeqs, *req.Seq)
		}
		done := len(ackedSeqs) >= 2
		mu.Unlock()
		resp, _ := json.Marshal(MessageAck{
			V:            1,
			Type:         "message.ack",
			ID:           req.ID,
			OK:           true,
			DeliveredAs:  DeliverFollowUp,
			Idle:         true,
			SessionID:    sessionID,
			ReceivedAtMs: time.Now().UnixMilli(),
		})
		if done {
			select {
			case <-allAcked:
			default:
				close(allAcked)
			}
		}
		return append(resp, '\n')
	})

	var connections atomic.Int32
	sse := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn := connections.Add(1)
		lastID := r.Header.Get("Last-Event-ID")
		if lastID == "" {
			lastID = r.URL.Query().Get("after")
		}
		if conn == 2 && lastID != "" && lastID != "0" {
			t.Errorf("reconnect saw advanced cursor %q after rejected delivery", lastID)
		}
		w.Header().Set("Content-Type", "text/event-stream")
		if conn == 1 {
			if _, err := os.Stat(cursorPath); !errors.Is(err, os.ErrNotExist) {
				t.Errorf("cursor existed before any ack: %v", err)
			}
		}
		fmt.Fprint(w, "id: 1\ndata: {\"type\":\"echo.item\",\"text\":\"one\"}\n\n")
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}
		if conn >= 2 {
			fmt.Fprint(w, "id: 2\ndata: {\"type\":\"echo.item\",\"text\":\"two\"}\n\n")
			if f, ok := w.(http.Flusher); ok {
				f.Flush()
			}
		}
		<-r.Context().Done()
	}))
	t.Cleanup(sse.Close)

	u, err := url.Parse(sse.URL)
	if err != nil {
		t.Fatal(err)
	}
	port, err := strconv.Atoi(u.Port())
	if err != nil {
		t.Fatal(err)
	}

	sink, err := NewAgentCoreSink(AgentCoreConfig{
		Source:      "echo",
		SessionID:   sessionID,
		SessionsDir: sessionsDir,
	})
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	errCh := make(chan error, 1)
	go func() {
		src := consume.StreamSource{
			Port:          port,
			SubjectID:     "sub-1",
			Consumer:      "channel",
			ExcludeOrigin: event.OriginAgent,
			Paths:         p,
			WindowAlive:   func(int) bool { return true },
		}
		errCh <- StreamToSink(ctx, src, sink, StreamOptions{})
	}()

	select {
	case <-allAcked:
	case <-time.After(10 * time.Second):
		t.Fatalf("timed out waiting for redelivery and ack; attempts=%d conns=%d", firstSeqAttempts.Load(), connections.Load())
	}

	deadline := time.Now().Add(2 * time.Second)
	for {
		raw, err := os.ReadFile(cursorPath)
		if err == nil && strings.TrimSpace(string(raw)) == "2" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("cursor file = %q (err=%v), want 2", strings.TrimSpace(string(raw)), err)
		}
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	<-errCh

	if firstSeqAttempts.Load() < 2 {
		t.Fatalf("expected seq 1 to be redelivered after error, got %d attempt(s)", firstSeqAttempts.Load())
	}
	mu.Lock()
	defer mu.Unlock()
	if len(ackedSeqs) < 2 || ackedSeqs[0] != 1 || ackedSeqs[1] != 2 {
		t.Fatalf("ackedSeqs = %v, want [1 2]", ackedSeqs)
	}
}

func TestDetectHarnessPi(t *testing.T) {
	env := func(m map[string]string) func(string) string {
		return func(k string) string { return m[k] }
	}
	tests := []struct {
		name string
		env  map[string]string
		want Harness
	}{
		{"pi session id", map[string]string{PiSessionEnv: "pi-1"}, HarnessPi},
		{"pi project dir", map[string]string{PiProjectDirEnv: "/repo"}, HarnessPi},
		{"pi coding agent dir alone", map[string]string{PiCodingAgentEnv: "/Users/dev/.pi/agent"}, HarnessUnknown},
		{"pi coding agent dir with claude", map[string]string{PiCodingAgentEnv: "/Users/dev/.pi/agent", "CLAUDE_CODE_SESSION_ID": "cc-1"}, HarnessClaudeCode},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := DetectHarness(env(tt.env)); got != tt.want {
				t.Fatalf("DetectHarness(%v) = %q, want %q", tt.env, got, tt.want)
			}
		})
	}
	if got := DefaultSinkName(HarnessPi); got != AgentCoreSinkName {
		t.Fatalf("DefaultSinkName(HarnessPi) = %q, want %q", got, AgentCoreSinkName)
	}
	if got := resolveSessionID(context.Background(), "", env(map[string]string{PiSessionEnv: "pi-99"}), nil); got != "pi-99" {
		t.Fatalf("resolveSessionID(PI_SESSION_ID) = %q, want pi-99", got)
	}
}

func TestAgentCoreSinkRejectsDeadSessionEntry(t *testing.T) {
	dir := t.TempDir()
	sock := tempSocketPath(t, "dead.sock")
	startMockDeliveryServer(t, sock, func(raw []byte) []byte {
		t.Error("dead session socket must not be dialed")
		return nil
	})
	writeRegistryFile(t, dir, SessionEntry{
		V:             1,
		ID:            "stale-pi",
		Harness:       "pi",
		PID:           os.Getpid(),
		PIDStartedMs:  1,
		Cwd:           "/repo",
		DeliverSocket: &sock,
		StartedAt:     time.Now().UTC().Format(time.RFC3339Nano),
	})
	sink, err := NewAgentCoreSink(AgentCoreConfig{
		Source:      "cc-present",
		SessionID:   "stale-pi",
		SessionsDir: dir,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := sink.Deliver(context.Background(), Event{Seq: 1, SubjectID: "sub-1", Data: "{}"}); err == nil {
		t.Fatal("expected error for stale session entry with mismatched pid_started_ms")
	}
}
