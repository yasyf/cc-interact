package delivery

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"testing"
)

func TestDetectHarnessPi(t *testing.T) {
	env := func(m map[string]string) func(string) string {
		return func(k string) string { return m[k] }
	}
	if got := DetectHarness(env(map[string]string{"PI_SESSION_ID": "s1", "CLAUDE_CODE_SESSION_ID": "cc1"})); got != HarnessPi {
		t.Fatalf("got %q, want %q", got, HarnessPi)
	}
	if got := DetectHarness(env(map[string]string{"PI_CODING_AGENT": "true"})); got != HarnessPi {
		t.Fatalf("got %q, want %q", got, HarnessPi)
	}
	if got := DetectHarness(env(map[string]string{"AI_AGENT": "pi"})); got != HarnessPi {
		t.Fatalf("got %q, want %q", got, HarnessPi)
	}
	if got := DetectHarness(env(map[string]string{HarnessEnv: "pi"})); got != HarnessPi {
		t.Fatalf("got %q, want %q", got, HarnessPi)
	}
	if got := DefaultSinkName(HarnessPi); got != PiChannelSinkName {
		t.Fatalf("DefaultSinkName(HarnessPi) = %q, want %q", got, PiChannelSinkName)
	}
	sid := resolveSessionID(context.Background(), "", env(map[string]string{
		"PI_SESSION_ID":          "pi-123",
		"CLAUDE_CODE_SESSION_ID": "cc-456",
	}), nil)
	if sid != "pi-123" {
		t.Fatalf("resolveSessionID = %q, want pi-123", sid)
	}
}

func TestPiChannelSinkDeliverAndResolve(t *testing.T) {
	dir, err := os.MkdirTemp("", "pi")
	if err != nil {
		t.Fatalf("mkdirtemp: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	sock := filepath.Join(dir, "c.sock")
	sessionID := "01a27e00-0000-7000-8000-000000000001"
	regPath := filepath.Join(dir, sessionID+".json")
	regBody, _ := json.Marshal(map[string]any{
		"id":             sessionID,
		"pid":            os.Getpid(),
		"cwd":            dir,
		"channel_socket": sock,
	})
	if err := os.WriteFile(regPath, regBody, 0o600); err != nil {
		t.Fatalf("write registry: %v", err)
	}

	ln, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatalf("listen unix: %v", err)
	}
	defer func() { _ = ln.Close() }()

	var gotReq PiDeliveryRequest
	mux := http.NewServeMux()
	mux.HandleFunc("POST /deliver", func(w http.ResponseWriter, r *http.Request) {
		if err := json.NewDecoder(r.Body).Decode(&gotReq); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(PiDeliveryResult{
			OK:          true,
			DeliveredAs: PiDeliverFollowUp,
			Idle:        true,
			SessionID:   sessionID,
		})
	})
	srv := &http.Server{Handler: mux}
	go func() { _ = srv.Serve(ln) }()
	defer func() { _ = srv.Close() }()

	t.Setenv(PiChannelSocketEnv, "")
	var delivered PiDeliveryResult
	sink, err := NewPiChannelSink(PiChannelConfig{
		Source:      "cc-present",
		SessionID:   sessionID,
		SessionsDir: dir,
		OnDelivered: func(_ Event, res PiDeliveryResult) { delivered = res },
	})
	if err != nil {
		t.Fatalf("NewPiChannelSink: %v", err)
	}
	if sink.SocketPath() != sock {
		t.Fatalf("SocketPath = %q, want %q", sink.SocketPath(), sock)
	}
	err = sink.Deliver(context.Background(), Event{
		SubjectID: "board-1",
		Seq:       7,
		Type:      "feedback.created",
		Data:      `{"text":"ship it"}`,
	})
	if err != nil {
		t.Fatalf("Deliver: %v", err)
	}
	if gotReq.Source != "cc-present" || gotReq.Seq != 7 || gotReq.Type != "feedback.created" || gotReq.DeliverAs != PiDeliverAuto {
		t.Fatalf("unexpected request: %+v", gotReq)
	}
	if !delivered.OK || delivered.DeliveredAs != PiDeliverFollowUp || !delivered.Idle {
		t.Fatalf("unexpected result: %+v", delivered)
	}
}

func TestPiChannelSinkPropagatesError(t *testing.T) {
	dir := t.TempDir()
	sock := filepath.Join(dir, "missing.sock")
	sink, err := NewPiChannelSink(PiChannelConfig{
		Source:     "cci",
		SocketPath: sock,
	})
	if err != nil {
		t.Fatalf("NewPiChannelSink: %v", err)
	}
	if err := sink.Deliver(context.Background(), Event{Seq: 1, Data: "hi"}); err == nil {
		t.Fatal("expected error delivering to missing socket")
	}
}
