package toolserver_test

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io/fs"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/yasyf/cc-interact/toolserver"
)

func sendFrame(t *testing.T, conn net.Conn, msg any) {
	t.Helper()
	raw, err := json.Marshal(msg)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	raw = append(raw, '\n')
	if err := conn.SetWriteDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatalf("set write deadline: %v", err)
	}
	if _, err := conn.Write(raw); err != nil {
		t.Fatalf("write: %v", err)
	}
}

func recvFrame(t *testing.T, conn net.Conn, r *bufio.Reader) []byte {
	t.Helper()
	if err := conn.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatalf("set read deadline: %v", err)
	}
	line, err := r.ReadBytes('\n')
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	return line
}

func TestShortenedSocketPointerAndCleanup(t *testing.T) {
	longDir := filepath.Join(t.TempDir(), strings.Repeat("a", 95))
	ln, err := toolserver.Listen(longDir, "pointer-demo", "2.0.0")
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	if ln.PointerPath == "" {
		_ = ln.Close()
		t.Fatal("expected pointer file for toolsDir > 103 bytes")
	}
	if len([]byte(ln.SocketPath)) > toolserver.MaxSocketPathBytes {
		_ = ln.Close()
		t.Fatalf("socket path exceeds %d bytes: %q", toolserver.MaxSocketPathBytes, ln.SocketPath)
	}

	raw, err := os.ReadFile(ln.PointerPath)
	if err != nil {
		_ = ln.Close()
		t.Fatalf("read pointer file: %v", err)
	}
	var ptr toolserver.PointerFile
	if err := json.Unmarshal(raw, &ptr); err != nil {
		_ = ln.Close()
		t.Fatalf("decode pointer file: %v", err)
	}
	if ptr.V != 1 || ptr.Name != "pointer-demo" || ptr.Socket != ln.SocketPath || ptr.Version != "2.0.0" {
		_ = ln.Close()
		t.Fatalf("unexpected pointer contents: %+v", ptr)
	}

	cat := toolserver.NewToolCatalog(toolserver.ToolNamespace{Name: "pointer-demo"}, "", []toolserver.Tool{
		{
			Name:        "ping",
			Description: "Ping tool",
			Handler: func(context.Context, json.RawMessage, func(string)) (string, bool) {
				return "pong", false
			},
		},
	})
	srv := toolserver.New(toolserver.Config{Name: "pointer-demo", Version: "2.0.0", Catalog: cat})
	ctx, cancel := context.WithCancel(context.Background())
	var serveErr error
	serveDone := make(chan struct{})
	go func() {
		serveErr = srv.Serve(ctx, ln)
		close(serveDone)
	}()
	t.Cleanup(func() {
		cancel()
		<-serveDone
		_ = ln.Close()
	})

	conn, err := net.DialTimeout("unix", ptr.Socket, 2*time.Second)
	if err != nil {
		t.Fatalf("dial pointer socket: %v", err)
	}
	defer func() { _ = conn.Close() }()
	r := bufio.NewReader(conn)
	sendFrame(t, conn, toolserver.ToolsListRequest{V: 1, Type: "tools.list", ID: "direct-list"})
	var listResp toolserver.ToolsListResponse
	if err := json.Unmarshal(recvFrame(t, conn, r), &listResp); err != nil {
		t.Fatalf("decode tools.list.ok: %v", err)
	}
	if listResp.Type != "tools.list.ok" || len(listResp.Tools) != 1 || listResp.Tools[0].Name != "ping" {
		t.Fatalf("unexpected direct list response: %+v", listResp)
	}
	if listResp.Tools[0].InputSchema["type"] != "object" {
		t.Fatalf("expected normalized input_schema type=object, got %+v", listResp.Tools[0].InputSchema)
	}

	_ = conn.Close()
	cancel()
	<-serveDone
	if serveErr != nil {
		t.Fatalf("Serve error: %v", serveErr)
	}
	if err := ln.Close(); err != nil {
		t.Fatalf("Close error: %v", err)
	}
	if _, err := os.Lstat(ln.SocketPath); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("shortened socket still exists after Close: %v", err)
	}
	if _, err := os.Lstat(ln.PointerPath); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("pointer file still exists after Close: %v", err)
	}
}

func TestDisconnectCancelsInFlightAndPanicRecovers(t *testing.T) {
	dir, err := os.MkdirTemp("/tmp", "cci-ts-unit-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })

	started := make(chan struct{}, 1)
	cancelled := make(chan struct{}, 1)

	cat := toolserver.NewToolCatalog(toolserver.ToolNamespace{Name: "unit"}, "", []toolserver.Tool{
		{
			Name:        "hang",
			Description: "Wait for context cancel",
			Handler: func(ctx context.Context, _ json.RawMessage, _ func(string)) (string, bool) {
				started <- struct{}{}
				<-ctx.Done()
				cancelled <- struct{}{}
				return "", true
			},
		},
		{
			Name:        "boom",
			Description: "Panic on call",
			Handler: func(context.Context, json.RawMessage, func(string)) (string, bool) {
				panic("unexpected explosion")
			},
		},
		{
			Name:        "ok",
			Description: "Succeed",
			Handler: func(context.Context, json.RawMessage, func(string)) (string, bool) {
				return "fine", false
			},
		},
	})

	ln, err := toolserver.Listen(dir, "unit", "1.0.0")
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	defer func() { _ = ln.Close() }()

	if _, err := toolserver.Listen(dir, "unit", "1.0.0"); err == nil {
		t.Fatal("Listen replaced a live socket")
	}

	srv := toolserver.New(toolserver.Config{Name: "unit", Version: "1.0.0", Catalog: cat})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- srv.Serve(ctx, ln) }()
	defer func() {
		cancel()
		<-done
	}()

	conn1, err := net.DialTimeout("unix", ln.SocketPath, 2*time.Second)
	if err != nil {
		t.Fatalf("dial conn1: %v", err)
	}
	sendFrame(t, conn1, toolserver.ToolsCallRequest{
		V:         1,
		Type:      "tools.call",
		ID:        "hang-1",
		Name:      "hang",
		Arguments: json.RawMessage(`{}`),
		Context:   toolserver.ToolCallContext{Harness: "pi", SessionID: "s1", CWD: dir},
	})
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("hang tool did not start")
	}
	_ = conn1.Close()
	select {
	case <-cancelled:
	case <-time.After(5 * time.Second):
		t.Fatal("disconnect did not cancel in-flight call")
	}

	conn2, err := net.DialTimeout("unix", ln.SocketPath, 2*time.Second)
	if err != nil {
		t.Fatalf("dial conn2: %v", err)
	}
	defer func() { _ = conn2.Close() }()
	r2 := bufio.NewReader(conn2)

	sendFrame(t, conn2, toolserver.ToolsCallRequest{
		V:         1,
		Type:      "tools.call",
		ID:        "boom-1",
		Name:      "boom",
		Arguments: json.RawMessage(`{}`),
		Context:   toolserver.ToolCallContext{Harness: "pi", SessionID: "s2", CWD: dir},
	})
	var errMsg toolserver.ErrorMessage
	if err := json.Unmarshal(recvFrame(t, conn2, r2), &errMsg); err != nil {
		t.Fatalf("decode panic error: %v", err)
	}
	if errMsg.Type != "error" || errMsg.ID != "boom-1" || errMsg.Code != "internal_error" {
		t.Fatalf("expected internal_error for panic, got %+v", errMsg)
	}

	sendFrame(t, conn2, toolserver.ToolsCallRequest{
		V:         1,
		Type:      "tools.call",
		ID:        "ok-1",
		Name:      "ok",
		Arguments: json.RawMessage(`{}`),
		Context:   toolserver.ToolCallContext{Harness: "pi", SessionID: "s2", CWD: dir},
	})
	var okRes toolserver.ToolsResultMessage
	if err := json.Unmarshal(recvFrame(t, conn2, r2), &okRes); err != nil {
		t.Fatalf("decode ok result: %v", err)
	}
	if okRes.Type != "tools.result" || okRes.IsError || len(okRes.Content) != 1 || okRes.Content[0].Text != "fine" {
		t.Fatalf("expected healthy call after panic, got %+v", okRes)
	}
}
