package delivery

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/yasyf/cc-interact/channel"
	"github.com/yasyf/cc-interact/consume"
	"github.com/yasyf/cc-interact/event"
	"github.com/yasyf/cc-interact/internal/testhome"
	"github.com/yasyf/daemonkit/paths"
)

type recordedNotification struct {
	method string
	params map[string]any
}

type fakeNotifier struct {
	mu    sync.Mutex
	calls []recordedNotification
	err   error
}

func (f *fakeNotifier) Notify(method string, params any) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return f.err
	}
	m, _ := params.(map[string]any)
	f.calls = append(f.calls, recordedNotification{method: method, params: m})
	return nil
}

type funcSink struct {
	name    string
	deliver func(context.Context, Event) error
}

func (f funcSink) Name() string                                { return f.name }
func (f funcSink) Deliver(ctx context.Context, ev Event) error { return f.deliver(ctx, ev) }

func TestDetectHarnessAndDefaultSink(t *testing.T) {
	cases := []struct {
		name     string
		env      map[string]string
		wantH    Harness
		wantSink string
	}{
		{
			name:     "empty environment defaults to claude-channel",
			env:      map[string]string{},
			wantH:    HarnessUnknown,
			wantSink: ClaudeChannelSinkName,
		},
		{
			name:     "claude code session selects claude-channel",
			env:      map[string]string{"CLAUDE_CODE_SESSION_ID": "sess-1"},
			wantH:    HarnessClaudeCode,
			wantSink: ClaudeChannelSinkName,
		},
		{
			name:     "cursor IDE selects cursor-mcp-app",
			env:      map[string]string{"CURSOR_VERSION": "2.0.0", "CURSOR_PROJECT_DIR": "/repo"},
			wantH:    HarnessCursorIDE,
			wantSink: CursorMcpAppSinkName,
		},
		{
			name:     "cursor-agent CLI selects watch-stream",
			env:      map[string]string{"CURSOR_AGENT": "1", "CURSOR_PROJECT_DIR": "/repo"},
			wantH:    HarnessCursorCLI,
			wantSink: WatchStreamSinkName,
		},
		{
			name:     "cursor cloud socket selects cursor-cloud-steer over IDE vars",
			env:      map[string]string{CursorAgentSocketEnv: "/run/cursor/api.sock", "CURSOR_VERSION": "2.0.0"},
			wantH:    HarnessCursorCloud,
			wantSink: CursorCloudSteerSinkName,
		},
		{
			name:     "explicit harness override wins",
			env:      map[string]string{HarnessEnv: string(HarnessClaudeCode), CursorAgentSocketEnv: "/run/cursor/api.sock"},
			wantH:    HarnessClaudeCode,
			wantSink: ClaudeChannelSinkName,
		},
		{
			name:     "pi session id selects HarnessPi",
			env:      map[string]string{PiSessionEnv: "pi-1"},
			wantH:    HarnessPi,
			wantSink: ClaudeChannelSinkName,
		},
		{
			name:     "pi project dir selects HarnessPi",
			env:      map[string]string{PiProjectDirEnv: "/repo"},
			wantH:    HarnessPi,
			wantSink: ClaudeChannelSinkName,
		},
		{
			name:     "pi coding agent dir alone stays unknown",
			env:      map[string]string{PiCodingAgentEnv: "/Users/dev/.pi/agent"},
			wantH:    HarnessUnknown,
			wantSink: ClaudeChannelSinkName,
		},
		{
			name:     "pi coding agent dir with claude selects claude-code",
			env:      map[string]string{PiCodingAgentEnv: "/Users/dev/.pi/agent", "CLAUDE_CODE_SESSION_ID": "cc-1"},
			wantH:    HarnessClaudeCode,
			wantSink: ClaudeChannelSinkName,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			gotH := DetectHarness(func(k string) string { return tc.env[k] })
			if gotH != tc.wantH {
				t.Fatalf("DetectHarness = %q, want %q", gotH, tc.wantH)
			}
			if gotSink := DefaultSinkName(gotH); gotSink != tc.wantSink {
				t.Fatalf("DefaultSinkName(%q) = %q, want %q", gotH, gotSink, tc.wantSink)
			}
		})
	}
}

func TestResolveSessionIDPriority(t *testing.T) {
	cases := []struct {
		name     string
		flag     string
		env      map[string]string
		extra    []string
		socketID string
		want     string
	}{
		{
			name:     "explicit flag beats everything",
			flag:     "flag-sess",
			env:      map[string]string{"CC_PRESENT_SESSION_ID": "env-sess", "CLAUDE_CODE_SESSION_ID": "cc-sess", CursorAgentSocketEnv: "/sock"},
			extra:    []string{"CC_PRESENT_SESSION_ID"},
			socketID: "bc-99",
			want:     "flag-sess",
		},
		{
			name:     "consumer env beats claude and socket",
			env:      map[string]string{"CC_PRESENT_SESSION_ID": "env-sess", "CLAUDE_CODE_SESSION_ID": "cc-sess", CursorAgentSocketEnv: "/sock"},
			extra:    []string{"CC_PRESENT_SESSION_ID"},
			socketID: "bc-99",
			want:     "env-sess",
		},
		{
			name:     "pi session beats claude and socket",
			env:      map[string]string{PiSessionEnv: "pi-99", "CLAUDE_CODE_SESSION_ID": "cc-sess", CursorAgentSocketEnv: "/sock"},
			socketID: "bc-99",
			want:     "pi-99",
		},
		{
			name:     "claude session beats socket",
			env:      map[string]string{"CLAUDE_CODE_SESSION_ID": "cc-sess", CursorAgentSocketEnv: "/sock"},
			socketID: "bc-99",
			want:     "cc-sess",
		},
		{
			name:     "cursor cloud socket resolves bcId when env unset",
			env:      map[string]string{CursorAgentSocketEnv: "/sock"},
			socketID: "bc-99",
			want:     "bc-99",
		},
		{
			name: "empty when nothing configured",
			env:  map[string]string{},
			want: "",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			socketCalls := 0
			got := resolveSessionID(
				context.Background(),
				tc.flag,
				func(k string) string { return tc.env[k] },
				func(_ context.Context, _ string) (string, error) {
					socketCalls++
					return tc.socketID, nil
				},
				tc.extra...,
			)
			if got != tc.want {
				t.Fatalf("resolveSessionID = %q, want %q", got, tc.want)
			}
			wantSocketCalls := 0
			if tc.flag == "" && tc.env["CC_PRESENT_SESSION_ID"] == "" && tc.env[PiSessionEnv] == "" && tc.env["CLAUDE_CODE_SESSION_ID"] == "" && tc.env[CursorAgentSocketEnv] != "" {
				wantSocketCalls = 1
			}
			if socketCalls != wantSocketCalls {
				t.Fatalf("socket calls = %d, want %d", socketCalls, wantSocketCalls)
			}
		})
	}
}

func TestClaudeChannelSink(t *testing.T) {
	n := &fakeNotifier{}
	sink := NewClaudeChannelSink(n, "")
	if sink.Name() != ClaudeChannelSinkName {
		t.Fatalf("Name = %q, want %q", sink.Name(), ClaudeChannelSinkName)
	}
	if sink.Method() != DefaultClaudeNotifyMethod {
		t.Fatalf("Method = %q, want %q", sink.Method(), DefaultClaudeNotifyMethod)
	}

	ev := Event{SubjectID: "sub-1", Seq: 3, Type: "comment.created", Data: `{"type":"comment.created","id":"c1"}`}
	if err := sink.Deliver(context.Background(), ev); err != nil {
		t.Fatalf("Deliver: %v", err)
	}
	if len(n.calls) != 1 {
		t.Fatalf("got %d notifications, want 1", len(n.calls))
	}
	call := n.calls[0]
	if call.method != DefaultClaudeNotifyMethod {
		t.Fatalf("method = %q, want %q", call.method, DefaultClaudeNotifyMethod)
	}
	if call.params["content"] != ev.Data {
		t.Fatalf("content = %v, want %q", call.params["content"], ev.Data)
	}
	meta := call.params["meta"].(map[string]any)
	if meta["type"] != "comment.created" || meta["subject_id"] != "sub-1" {
		t.Fatalf("meta = %+v", meta)
	}

	n.err = errors.New("broken pipe")
	if err := sink.Deliver(context.Background(), ev); err == nil {
		t.Fatal("expected notifier error to propagate")
	}

	if err := NewClaudeChannelSink(nil, "").Deliver(context.Background(), ev); err == nil {
		t.Fatal("expected error for nil notifier")
	}
}

func TestWatchStreamSink(t *testing.T) {
	var buf bytes.Buffer
	sink := NewWatchStreamSink(&buf)
	if sink.Name() != WatchStreamSinkName {
		t.Fatalf("Name = %q, want %q", sink.Name(), WatchStreamSinkName)
	}
	if err := sink.Deliver(context.Background(), Event{Data: `{"type":"a"}`}); err != nil {
		t.Fatalf("Deliver 1: %v", err)
	}
	if err := sink.Deliver(context.Background(), Event{Data: `{"type":"b"}`}); err != nil {
		t.Fatalf("Deliver 2: %v", err)
	}
	want := "{\"type\":\"a\"}\n{\"type\":\"b\"}\n"
	if buf.String() != want {
		t.Fatalf("output = %q, want %q", buf.String(), want)
	}
	if err := NewWatchStreamSink(nil).Deliver(context.Background(), Event{Data: "{}"}); err == nil {
		t.Fatal("expected error for nil writer")
	}
}

func TestMultiSink(t *testing.T) {
	var order []string
	errBoom := errors.New("boom")
	m := NewMultiSink(
		nil,
		funcSink{name: "first", deliver: func(_ context.Context, _ Event) error {
			order = append(order, "first")
			return errBoom
		}},
		funcSink{name: "second", deliver: func(_ context.Context, _ Event) error {
			order = append(order, "second")
			return nil
		}},
	)
	if m.Name() != "multi" {
		t.Fatalf("Name = %q, want multi", m.Name())
	}
	err := m.Deliver(context.Background(), Event{Type: "x"})
	if !errors.Is(err, errBoom) {
		t.Fatalf("Deliver error = %v, want %v", err, errBoom)
	}
	if len(order) != 2 || order[0] != "first" || order[1] != "second" {
		t.Fatalf("order = %v, want [first second]", order)
	}
}

func TestStreamToSinkFilterStopAndWindowMoved(t *testing.T) {
	t.Run("filter skips unadmitted types and stopAfter terminates cleanly", func(t *testing.T) {
		testhome.Isolate(t)
		sse := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = fmt.Fprint(w, "id: 1\ndata: {\"type\":\"noise\"}\n\n")
			_, _ = fmt.Fprint(w, "id: 2\ndata: {\"type\":\"submit\",\"ok\":true}\n\n")
			_, _ = fmt.Fprint(w, "id: 3\ndata: {\"type\":\"after\"}\n\n")
		}))
		t.Cleanup(sse.Close)

		var got []Event
		sink := funcSink{name: "rec", deliver: func(_ context.Context, ev Event) error {
			got = append(got, ev)
			return nil
		}}
		src := consume.StreamSource{
			Port:      mustPort(t, sse),
			SubjectID: "sub-1",
			Consumer:  "test-sink",
			Paths:     paths.Paths{App: ".cc-delivery-test"},
		}
		err := StreamToSink(context.Background(), src, sink, StreamOptions{
			Filter:    func(typ string) bool { return typ != "noise" },
			StopAfter: func(ev Event) bool { return ev.Type == "submit" },
		})
		if err != nil {
			t.Fatalf("StreamToSink: %v", err)
		}
		if len(got) != 1 || got[0].Seq != 2 || got[0].Type != "submit" || got[0].SubjectID != "sub-1" {
			t.Fatalf("delivered = %+v, want single submit event at seq 2", got)
		}
		cursor, err := consume.Cursor(src.Paths, "sub-1", "test-sink")
		if err != nil || cursor != 2 {
			t.Fatalf("cursor = %d (err=%v), want 2", cursor, err)
		}
	})

	t.Run("window moved returns ErrWindowMoved without calling sink", func(t *testing.T) {
		testhome.Isolate(t)
		sse := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = fmt.Fprintf(w, "data: {\"type\":%q}\n\n", event.TypeWindowMoved)
		}))
		t.Cleanup(sse.Close)

		called := false
		sink := funcSink{name: "rec", deliver: func(_ context.Context, _ Event) error {
			called = true
			return nil
		}}
		src := consume.StreamSource{
			Port:      mustPort(t, sse),
			SubjectID: "boot",
			Consumer:  "test-moved",
			Paths:     paths.Paths{App: ".cc-delivery-test"},
		}
		err := StreamToSink(context.Background(), src, sink, StreamOptions{})
		if !errors.Is(err, channel.ErrWindowMoved) {
			t.Fatalf("err = %v, want channel.ErrWindowMoved", err)
		}
		if called {
			t.Fatal("sink must not be called for window_moved frame")
		}
	})

	t.Run("delivery error preserves cursor for at-least-once retry", func(t *testing.T) {
		testhome.Isolate(t)
		var attempts atomic.Int32
		sse := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			lastID := r.Header.Get("Last-Event-ID")
			if lastID != "" {
				t.Errorf("Last-Event-ID = %q after failed delivery, want empty", lastID)
			}
			_, _ = fmt.Fprint(w, "id: 1\ndata: {\"type\":\"submit\"}\n\n")
		}))
		t.Cleanup(sse.Close)

		sink := funcSink{name: "flaky", deliver: func(_ context.Context, _ Event) error {
			if attempts.Add(1) == 1 {
				return errors.New("temporary failure")
			}
			return nil
		}}
		src := consume.StreamSource{
			Port:      mustPort(t, sse),
			SubjectID: "sub-retry",
			Consumer:  "test-retry",
			Paths:     paths.Paths{App: ".cc-delivery-test"},
		}
		err := StreamToSink(context.Background(), src, sink, StreamOptions{
			StopAfter: func(ev Event) bool { return ev.Type == "submit" },
		})
		if err != nil {
			t.Fatalf("StreamToSink: %v", err)
		}
		if got := attempts.Load(); got != 2 {
			t.Fatalf("attempts = %d, want 2", got)
		}
	})

	t.Run("nil sink returns error", func(t *testing.T) {
		err := StreamToSink(context.Background(), consume.StreamSource{}, nil, StreamOptions{})
		if err == nil || !strings.Contains(err.Error(), "nil sink") {
			t.Fatalf("err = %v, want nil sink error", err)
		}
	})
}

func mustPort(t *testing.T, srv *httptest.Server) int {
	t.Helper()
	u, err := url.Parse(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	port, err := strconv.Atoi(u.Port())
	if err != nil {
		t.Fatal(err)
	}
	return port
}
