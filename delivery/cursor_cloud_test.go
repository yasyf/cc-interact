package delivery

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/yasyf/cc-interact/consume"
	"github.com/yasyf/cc-interact/daemon"
	"github.com/yasyf/cc-interact/event"
	"github.com/yasyf/cc-interact/internal/testhome"
	"github.com/yasyf/cc-interact/subject"
	"github.com/yasyf/daemonkit"
	"github.com/yasyf/daemonkit/paths"
)

// startFakeAgentSocket serves an HTTP handler over a short-path Unix socket
// mimicking CURSOR_AGENT_SOCKET (/run/cursor/api.sock).
func startFakeAgentSocket(t *testing.T, handler http.Handler) string {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", "cci-cursor-sock-")
	if err != nil {
		t.Fatalf("mkdir temp: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	sockPath := filepath.Join(dir, "api.sock")
	ln, err := net.Listen("unix", sockPath)
	if err != nil {
		t.Fatalf("listen unix %s: %v", sockPath, err)
	}
	srv := &http.Server{Handler: handler}
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(func() {
		_ = srv.Close()
		_ = ln.Close()
	})
	return sockPath
}

func TestReadCursorAgentID(t *testing.T) {
	t.Run("reads trimmed bcId from explicit socket path", func(t *testing.T) {
		var gotMethod, gotPath string
		sock := startFakeAgentSocket(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			gotMethod, gotPath = r.Method, r.URL.Path
			w.Header().Set("Content-Type", "text/plain; charset=utf-8")
			_, _ = w.Write([]byte("bc-11111111-2222-3333-4444-555555555555\n"))
		}))
		id, err := ReadCursorAgentID(context.Background(), sock)
		if err != nil {
			t.Fatalf("ReadCursorAgentID: %v", err)
		}
		if gotMethod != http.MethodGet || gotPath != "/v1/meta-data/agent/id" {
			t.Fatalf("request = %s %s, want GET /v1/meta-data/agent/id", gotMethod, gotPath)
		}
		if id != "bc-11111111-2222-3333-4444-555555555555" {
			t.Fatalf("id = %q, want trimmed bcId", id)
		}
	})

	t.Run("reads from CURSOR_AGENT_SOCKET env when socketPath empty", func(t *testing.T) {
		sock := startFakeAgentSocket(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write([]byte("bc-from-env"))
		}))
		t.Setenv(CursorAgentSocketEnv, sock)
		id, err := ReadCursorAgentID(context.Background(), "")
		if err != nil {
			t.Fatalf("ReadCursorAgentID: %v", err)
		}
		if id != "bc-from-env" {
			t.Fatalf("id = %q, want bc-from-env", id)
		}
	})

	t.Run("non-200 status returns error", func(t *testing.T) {
		sock := startFakeAgentSocket(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Error(w, "forbidden", http.StatusForbidden)
		}))
		if _, err := ReadCursorAgentID(context.Background(), sock); err == nil || !strings.Contains(err.Error(), "403") {
			t.Fatalf("err = %v, want 403 error", err)
		}
	})

	t.Run("empty body returns error", func(t *testing.T) {
		sock := startFakeAgentSocket(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write([]byte("   \n"))
		}))
		if _, err := ReadCursorAgentID(context.Background(), sock); err == nil || !strings.Contains(err.Error(), "empty") {
			t.Fatalf("err = %v, want empty id error", err)
		}
	})

	t.Run("missing socket returns error", func(t *testing.T) {
		if _, err := ReadCursorAgentID(context.Background(), "/tmp/nonexistent-cursor-sock-xyz.sock"); err == nil {
			t.Fatal("expected error for missing socket")
		}
	})
}

func TestCursorCloudSteerSinkDelivery(t *testing.T) {
	t.Run("missing API key fails fast at construction", func(t *testing.T) {
		t.Setenv(CursorAPIKeyEnv, "")
		_, err := NewCursorCloudSteerSink(context.Background(), CursorCloudSteerConfig{AgentID: "bc-1"})
		if err == nil || !strings.Contains(err.Error(), CursorAPIKeyEnv) {
			t.Fatalf("err = %v, want missing %s error", err, CursorAPIKeyEnv)
		}
	})

	t.Run("resolves bcId via socket and posts strict steer payload", func(t *testing.T) {
		sock := startFakeAgentSocket(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write([]byte("bc-cloud-42"))
		}))
		t.Setenv(CursorAgentSocketEnv, sock)
		t.Setenv(CursorAPIKeyEnv, "key-from-env")

		var (
			mu       sync.Mutex
			requests []struct {
				method string
				path   string
				auth   string
				ctype  string
				body   map[string]any
			}
		)
		api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var body map[string]any
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				t.Errorf("decode body: %v", err)
			}
			mu.Lock()
			requests = append(requests, struct {
				method string
				path   string
				auth   string
				ctype  string
				body   map[string]any
			}{
				method: r.Method,
				path:   r.URL.Path,
				auth:   r.Header.Get("Authorization"),
				ctype:  r.Header.Get("Content-Type"),
				body:   body,
			})
			callNum := len(requests)
			mu.Unlock()

			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusAccepted)
			if callNum == 1 {
				_, _ = w.Write([]byte(`{"delivery":"steered","runId":"run-abc"}`))
			} else {
				_, _ = w.Write([]byte(`{"delivery":"queued"}`))
			}
		}))
		t.Cleanup(api.Close)

		var results []SteerResult
		sink, err := NewCursorCloudSteerSink(context.Background(), CursorCloudSteerConfig{
			BaseURL: api.URL,
			Filter: func(ev Event) bool {
				return ev.Type == "submit" || ev.Type == "feedback.created"
			},
			OnDelivered: func(_ Event, res SteerResult) {
				results = append(results, res)
			},
		})
		if err != nil {
			t.Fatalf("NewCursorCloudSteerSink: %v", err)
		}
		if sink.Name() != CursorCloudSteerSinkName {
			t.Fatalf("Name = %q, want %q", sink.Name(), CursorCloudSteerSinkName)
		}
		if sink.AgentID() != "bc-cloud-42" {
			t.Fatalf("AgentID = %q, want bc-cloud-42", sink.AgentID())
		}

		// Filtered event must not invoke Cloud API.
		if err := sink.Deliver(context.Background(), Event{SubjectID: "sub-1", Seq: 1, Type: "viewer.ping", Data: `{"type":"viewer.ping"}`}); err != nil {
			t.Fatalf("Deliver filtered: %v", err)
		}
		// Two actionable events trigger steer requests.
		if err := sink.Deliver(context.Background(), Event{SubjectID: "sub-1", Seq: 2, Type: "submit", Data: `{"type":"submit","verdict":"approved"}`}); err != nil {
			t.Fatalf("Deliver submit: %v", err)
		}
		if err := sink.Deliver(context.Background(), Event{SubjectID: "sub-1", Seq: 3, Type: "feedback.created", Data: `{"type":"feedback.created","note":"fix typo"}`}); err != nil {
			t.Fatalf("Deliver feedback: %v", err)
		}

		mu.Lock()
		defer mu.Unlock()
		if len(requests) != 2 {
			t.Fatalf("got %d API requests, want 2", len(requests))
		}
		req0 := requests[0]
		if req0.method != http.MethodPost || req0.path != "/v1/agents/bc-cloud-42/runs" {
			t.Fatalf("request 0 = %s %s, want POST /v1/agents/bc-cloud-42/runs", req0.method, req0.path)
		}
		if req0.auth != "Bearer key-from-env" {
			t.Fatalf("Authorization = %q, want Bearer key-from-env", req0.auth)
		}
		if req0.ctype != "application/json" {
			t.Fatalf("Content-Type = %q, want application/json", req0.ctype)
		}
		// Cursor Cloud API forbids any top-level fields other than prompt and delivery.
		if len(req0.body) != 2 {
			t.Fatalf("steer request top-level keys = %+v, want strictly {prompt, delivery}", req0.body)
		}
		if req0.body["delivery"] != DeliverySteer {
			t.Fatalf("delivery = %v, want %q", req0.body["delivery"], DeliverySteer)
		}
		promptObj, ok := req0.body["prompt"].(map[string]any)
		if !ok || !strings.Contains(promptObj["text"].(string), "approved") {
			t.Fatalf("prompt = %+v, want text containing event payload", req0.body["prompt"])
		}

		if len(results) != 2 || results[0].Delivery != "steered" || results[0].RunID != "run-abc" || results[1].Delivery != "queued" || results[1].RunID != "" {
			t.Fatalf("OnDelivered results = %+v", results)
		}
	})

	t.Run("structured Cloud API errors map to CursorCloudError", func(t *testing.T) {
		cases := []struct {
			name       string
			status     int
			retryAfter string
			body       string
			wantCode   string
			wantMsg    string
		}{
			{
				name:     "400 validation_error",
				status:   http.StatusBadRequest,
				body:     `{"error":{"code":"validation_error","message":"Follow-ups and steers to subagents are not supported."}}`,
				wantCode: "validation_error",
				wantMsg:  "Follow-ups and steers to subagents are not supported.",
			},
			{
				name:       "429 rate_limit_exceeded",
				status:     http.StatusTooManyRequests,
				retryAfter: "15",
				body:       `{"error":{"code":"rate_limit_exceeded","message":"Too many requests"}}`,
				wantCode:   "rate_limit_exceeded",
				wantMsg:    "Too many requests",
			},
			{
				name:     "500 plain text fallback",
				status:   http.StatusInternalServerError,
				body:     "upstream error",
				wantCode: "",
				wantMsg:  "upstream error",
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if tc.retryAfter != "" {
						w.Header().Set("Retry-After", tc.retryAfter)
					}
					w.WriteHeader(tc.status)
					_, _ = w.Write([]byte(tc.body))
				}))
				t.Cleanup(api.Close)

				sink, err := NewCursorCloudSteerSink(context.Background(), CursorCloudSteerConfig{
					AgentID: "bc-err",
					APIKey:  "tok",
					BaseURL: api.URL,
				})
				if err != nil {
					t.Fatalf("NewCursorCloudSteerSink: %v", err)
				}
				err = sink.Deliver(context.Background(), Event{SubjectID: "s", Seq: 1, Type: "submit", Data: `{"type":"submit"}`})
				var cloudErr *CursorCloudError
				if !errors.As(err, &cloudErr) {
					t.Fatalf("err = %T (%v), want *CursorCloudError", err, err)
				}
				if cloudErr.StatusCode != tc.status || cloudErr.Code != tc.wantCode || cloudErr.Message != tc.wantMsg || cloudErr.RetryAfter != tc.retryAfter {
					t.Fatalf("cloudErr = %+v, want status=%d code=%q msg=%q retryAfter=%q", cloudErr, tc.status, tc.wantCode, tc.wantMsg, tc.retryAfter)
				}
			})
		}
	})
}

// TestCursorCloudSteerIntegrationWithDaemonSSE proves the full end-to-end
// pipeline: real SQLite-backed daemon.Server -> real /events SSE stream ->
// delivery.StreamToSink -> CursorCloudSteerSink (resolving bcId over a real
// Unix socket) -> mock Cursor Cloud Agents API receiving delivery: "steer".
func TestCursorCloudSteerIntegrationWithDaemonSSE(t *testing.T) {
	home, err := os.MkdirTemp("/tmp", "cci-cloud-int-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(home) })
	testhome.Set(t, home)

	sock := startFakeAgentSocket(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("bc-live-agent-99"))
	}))

	steered := make(chan map[string]any, 4)
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/agents/bc-live-agent-99/runs" {
			t.Errorf("unexpected path %s", r.URL.Path)
		}
		if r.Header.Get("Authorization") != "Bearer test-cloud-key" {
			t.Errorf("unexpected auth %q", r.Header.Get("Authorization"))
		}
		var body map[string]any
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Errorf("decode steer body: %v", err)
		}
		steered <- body
		w.WriteHeader(http.StatusAccepted)
		_, _ = w.Write([]byte(`{"delivery":"steered","runId":"run-live-1"}`))
	}))
	t.Cleanup(api.Close)

	appPaths := paths.Paths{App: ".cc-cloud-int"}
	if err := appPaths.EnsureStateDir(); err != nil {
		t.Fatal(err)
	}
	spec := daemon.Spec(daemonkit.Daemon{Label: "cci-cloud-int"})
	srv, err := daemon.New(daemon.Config{
		AppName:        "cc-cloud-int",
		Paths:          appPaths,
		Daemon:         spec,
		RuntimeBuild:   "1.0.0",
		ActiveStatuses: []string{"open"},
	})
	if err != nil {
		t.Fatalf("daemon.New: %v", err)
	}

	const opStart daemon.Op = "start"
	srv.Register(opStart, func(hc daemon.HandlerCtx) daemon.Reply {
		s, _, err := hc.Subjects.Start(hc.Ctx, hc.Window, hc.Scope, "board-1", subject.Lifecycle{Initial: "open", Closed: "closed"}, false)
		if err != nil {
			return daemon.Reply{OK: false, Error: err.Error()}
		}
		return daemon.Reply{OK: true, SubjectID: s.ID, HTTPPort: hc.HTTPPort}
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

	// Wait for daemon readiness and create a subject.
	client, err := daemon.NewClient(spec)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer func() { _ = client.Close() }()

	var startReply daemon.Reply
	deadline := time.Now().Add(5 * time.Second)
	for {
		callCtx, callCancel := context.WithTimeout(context.Background(), 250*time.Millisecond)
		r, callErr := client.Do(callCtx, daemon.Envelope{Op: opStart, Session: "bc-live-agent-99", Scope: "/repo"})
		callCancel()
		if callErr == nil && r.OK {
			startReply = r
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("daemon never became ready: %v", callErr)
		}
		time.Sleep(15 * time.Millisecond)
	}

	sink, err := NewCursorCloudSteerSink(context.Background(), CursorCloudSteerConfig{
		SocketPath: sock,
		APIKey:     "test-cloud-key",
		BaseURL:    api.URL,
		Filter: func(ev Event) bool {
			return ev.Type == "submit"
		},
		FormatPrompt: func(ev Event) string {
			return "Board submitted for " + ev.SubjectID + ": " + ev.Data
		},
	})
	if err != nil {
		t.Fatalf("NewCursorCloudSteerSink: %v", err)
	}

	streamCtx, cancelStream := context.WithCancel(context.Background())
	streamDone := make(chan error, 1)
	go func() {
		streamDone <- StreamToSink(streamCtx, consume.StreamSource{
			Port:          startReply.HTTPPort,
			SubjectID:     startReply.SubjectID,
			Consumer:      "cursor-cloud-steer",
			ExcludeOrigin: event.OriginAgent,
			Paths:         appPaths,
		}, sink, StreamOptions{
			StopAfter: func(ev Event) bool { return ev.Type == "submit" },
		})
	}()

	// Append an agent-origin event (excluded by SSE), a non-actionable human
	// event (filtered by sink), and a submit event (steered).
	if _, err := srv.Append(context.Background(), &event.Event{
		SubjectID: startReply.SubjectID, Origin: event.OriginAgent, Type: "submit",
		Payload: json.RawMessage(`{"type":"submit","from":"agent-echo"}`),
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := srv.Append(context.Background(), &event.Event{
		SubjectID: startReply.SubjectID, Origin: event.OriginHuman, Type: "card.selected",
		Payload: json.RawMessage(`{"type":"card.selected","card":"c1"}`),
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := srv.Append(context.Background(), &event.Event{
		SubjectID: startReply.SubjectID, Origin: event.OriginHuman, Type: "submit",
		Payload: json.RawMessage(`{"type":"submit","decision":"ship"}`),
	}); err != nil {
		t.Fatal(err)
	}

	select {
	case got := <-steered:
		if got["delivery"] != DeliverySteer {
			t.Fatalf("delivery = %v, want %q", got["delivery"], DeliverySteer)
		}
		text := got["prompt"].(map[string]any)["text"].(string)
		if !strings.Contains(text, `"decision":"ship"`) {
			t.Fatalf("prompt text = %q, want submit payload", text)
		}
		if strings.Contains(text, "agent-echo") {
			t.Fatalf("agent-origin event echoed into steer: %q", text)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("submit event never steered the Cloud API")
	}

	cancelStream()
	select {
	case err := <-streamDone:
		if err != nil {
			t.Fatalf("StreamToSink: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("stream goroutine did not exit")
	}
}
