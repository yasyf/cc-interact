package toolserver

import (
	"bufio"
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"
)

// Config builds a Server implementing Agent Core Protocol v1 section 4.
type Config struct {
	Name             string
	Version          string
	Instructions     string
	Catalog          Catalog
	DefaultTimeout   time.Duration
	WriteTimeout     time.Duration
	BroadcastTimeout time.Duration
	DrainTimeout     time.Duration
}

// Server serves Agent Core Protocol v1 section 4 tool requests over a Unix
// domain socket listener.
type Server struct {
	name             string
	version          string
	instructions     string
	catalog          Catalog
	startedAt        time.Time
	defaultTimeout   time.Duration
	writeTimeout     time.Duration
	broadcastTimeout time.Duration
	drainTimeout     time.Duration

	mu        sync.Mutex
	conns     map[*clientConn]struct{}
	draining  atomic.Bool
	notifyWG  sync.WaitGroup
	forceCh   chan struct{}
	forceOnce sync.Once
}

type clientConn struct {
	netConn    net.Conn
	writeMu    sync.Mutex
	ctx        context.Context
	cancel     context.CancelFunc
	inFlightMu sync.Mutex
	inFlight   map[string]*inFlightCall
	callsWG    sync.WaitGroup
}

type inFlightCall struct {
	cancel    context.CancelFunc
	cancelled atomic.Bool
	reason    atomic.Value
}

// New constructs a Server from cfg.
func New(cfg Config) *Server {
	return &Server{
		name:             cfg.Name,
		version:          cmp.Or(cfg.Version, "dev"),
		instructions:     cfg.Instructions,
		catalog:          cfg.Catalog,
		startedAt:        time.Now(),
		defaultTimeout:   cmp.Or(cfg.DefaultTimeout, DefaultTimeout),
		writeTimeout:     cmp.Or(cfg.WriteTimeout, DefaultWriteTimeout),
		broadcastTimeout: cmp.Or(cfg.BroadcastTimeout, DefaultBroadcastTimeout),
		drainTimeout:     cmp.Or(cfg.DrainTimeout, DefaultDrainTimeout),
		conns:            map[*clientConn]struct{}{},
		forceCh:          make(chan struct{}),
	}
}

// CancelCalls forces immediate cancellation of all in-flight tool calls during
// shutdown drain.
func (s *Server) CancelCalls() {
	s.forceOnce.Do(func() {
		close(s.forceCh)
	})
}

// NotifyToolsChanged broadcasts a tools.changed notification to all connected
// clients.
func (s *Server) NotifyToolsChanged(reason string) {
	s.mu.Lock()
	targets := make([]*clientConn, 0, len(s.conns))
	for cc := range s.conns {
		targets = append(targets, cc)
	}
	s.mu.Unlock()
	if len(targets) == 0 {
		return
	}
	msg := ToolsChangedMessage{
		V:      ProtocolVersion,
		Type:   "tools.changed",
		Reason: reason,
	}
	for _, cc := range targets {
		s.notifyWG.Go(func() {
			if err := writeFrame(cc.netConn, &cc.writeMu, msg, DefaultControlFrameBytes, s.broadcastTimeout); err != nil {
				cc.abort()
			}
		})
	}
}

// Serve accepts connections on ln until ctx is cancelled, then drains
// in-flight calls up to DrainTimeout or CancelCalls before returning.
func (s *Server) Serve(ctx context.Context, ln net.Listener) error {
	serveCtx, stopServe := context.WithCancel(ctx)
	defer stopServe()

	callBaseCtx, forceCancelCalls := context.WithCancel(context.WithoutCancel(ctx))
	defer forceCancelCalls()

	var connWG sync.WaitGroup
	var watcherWG sync.WaitGroup
	watcherWG.Go(func() {
		<-serveCtx.Done()
		s.draining.Store(true)
		_ = ln.Close()
		s.closeIdleConns()
	})

	var acceptErr error
	for {
		conn, err := ln.Accept()
		if err != nil {
			if serveCtx.Err() == nil && !errors.Is(err, net.ErrClosed) {
				acceptErr = err
			}
			break
		}
		if s.draining.Load() {
			_ = conn.Close()
			continue
		}
		cc := s.trackConn(callBaseCtx, conn)
		connWG.Go(func() {
			defer s.untrackConn(cc)
			s.serveConn(cc)
		})
	}

	stopServe()
	s.draining.Store(true)
	s.closeIdleConns()

	drained := make(chan struct{})
	go func() {
		connWG.Wait()
		close(drained)
	}()

	drainTimer := time.NewTimer(s.drainTimeout)
	select {
	case <-drained:
		drainTimer.Stop()
	case <-drainTimer.C:
		forceCancelCalls()
		s.closeAllConns()
		<-drained
	case <-s.forceCh:
		drainTimer.Stop()
		forceCancelCalls()
		s.closeAllConns()
		<-drained
	}

	watcherWG.Wait()
	s.notifyWG.Wait()
	return acceptErr
}

func (s *Server) trackConn(parent context.Context, conn net.Conn) *clientConn {
	cctx, cancel := context.WithCancel(parent)
	cc := &clientConn{
		netConn:  conn,
		ctx:      cctx,
		cancel:   cancel,
		inFlight: map[string]*inFlightCall{},
	}
	s.mu.Lock()
	s.conns[cc] = struct{}{}
	s.mu.Unlock()
	return cc
}

func (s *Server) untrackConn(cc *clientConn) {
	cc.cancel()
	s.mu.Lock()
	delete(s.conns, cc)
	s.mu.Unlock()
	_ = cc.netConn.Close()
}

func (s *Server) closeIdleConns() {
	s.mu.Lock()
	targets := make([]*clientConn, 0, len(s.conns))
	for cc := range s.conns {
		targets = append(targets, cc)
	}
	s.mu.Unlock()
	for _, cc := range targets {
		cc.inFlightMu.Lock()
		idle := len(cc.inFlight) == 0
		cc.inFlightMu.Unlock()
		if idle {
			_ = cc.netConn.Close()
		}
	}
}

func (s *Server) closeAllConns() {
	s.mu.Lock()
	targets := make([]*clientConn, 0, len(s.conns))
	for cc := range s.conns {
		targets = append(targets, cc)
	}
	s.mu.Unlock()
	for _, cc := range targets {
		cc.cancel()
		_ = cc.netConn.Close()
	}
}

func (cc *clientConn) abort() {
	cc.cancel()
	_ = cc.netConn.Close()
}

func (s *Server) serveConn(cc *clientConn) {
	defer cc.callsWG.Wait()
	reader := bufio.NewReaderSize(cc.netConn, 64*1024)
	for {
		line, err := readLine(reader, DefaultToolFrameBytes)
		if err != nil {
			if errors.Is(err, errFrameTooLarge) {
				_ = s.sendError(cc, "", "frame_too_large", err.Error(), nil, nil)
				cc.abort()
				return
			}
			if !errors.Is(err, io.EOF) && !errors.Is(err, net.ErrClosed) {
				cc.abort()
			} else if !s.draining.Load() {
				cc.abort()
			}
			return
		}
		if len(bytes.TrimSpace(line)) == 0 {
			continue
		}
		var env Envelope
		if err := json.Unmarshal(line, &env); err != nil {
			if s.sendError(cc, "", "invalid_json", fmt.Sprintf("decode envelope: %v", err), nil, nil) != nil {
				cc.abort()
				return
			}
			continue
		}
		if env.V != ProtocolVersion {
			_ = s.sendError(cc, env.ID, "unsupported_version", fmt.Sprintf("unsupported protocol version %d", env.V), nil, map[string]any{
				"supported_min_v": ProtocolVersion,
				"supported_max_v": ProtocolVersion,
			})
			cc.abort()
			return
		}
		var keepOpen bool
		switch env.Type {
		case "hello":
			keepOpen = s.handleHello(cc, env.ID, line)
		case "health.ping":
			keepOpen = s.handleHealthPing(cc, env.ID, line)
		case "tools.list":
			keepOpen = s.handleToolsList(cc, env.ID, line)
		case "tools.call":
			keepOpen = s.handleToolsCall(cc, env.ID, line)
		case "tools.cancel":
			s.handleToolsCancel(cc, line)
			keepOpen = true
		default:
			keepOpen = s.sendError(cc, env.ID, "unknown_type", fmt.Sprintf("unknown message type %q", env.Type), nil, nil) == nil
		}
		if !keepOpen {
			cc.abort()
			return
		}
	}
}

func (s *Server) handleHello(cc *clientConn, envID string, raw []byte) bool {
	if len(raw) > DefaultControlFrameBytes {
		_ = s.sendError(cc, envID, "frame_too_large", "hello exceeds 64 KiB control frame limit", nil, nil)
		return false
	}
	var req HelloRequest
	if err := json.Unmarshal(raw, &req); err != nil {
		return s.sendError(cc, envID, "invalid_json", fmt.Sprintf("decode hello: %v", err), nil, nil) == nil
	}
	if req.ID == "" || req.MinV < 1 || req.MaxV < 1 || req.Client.Name == "" || req.Client.Version == "" || req.Client.PID < 1 {
		return s.sendError(cc, cmp.Or(req.ID, envID), "invalid_request", "hello requires id, min_v>=1, max_v>=1, and client {name, version, pid>=1}", nil, nil) == nil
	}
	if req.Client.Harness != "" && !validHarness(req.Client.Harness) {
		return s.sendError(cc, req.ID, "invalid_request", fmt.Sprintf("unsupported client harness %q", req.Client.Harness), nil, nil) == nil
	}
	if req.MinV > req.MaxV || req.MinV > ProtocolVersion || req.MaxV < ProtocolVersion {
		_ = s.sendError(cc, req.ID, "unsupported_version", fmt.Sprintf("requested version range [%d,%d] excludes v%d", req.MinV, req.MaxV, ProtocolVersion), nil, map[string]any{
			"supported_min_v": ProtocolVersion,
			"supported_max_v": ProtocolVersion,
		})
		return false
	}
	resp := HelloResponse{
		V:         ProtocolVersion,
		Type:      "hello.ok",
		ID:        req.ID,
		SelectedV: ProtocolVersion,
		Server: ServerInfo{
			Name:         s.name,
			Version:      s.version,
			PID:          os.Getpid(),
			Role:         "tool_daemon",
			Instructions: s.instructions,
		},
		Capabilities: []string{"streaming", "cancel", "structured_content", "tools_changed"},
		Limits: &Limits{
			MaxFrameBytes:    DefaultToolFrameBytes,
			DefaultTimeoutMS: int(s.defaultTimeout / time.Millisecond),
		},
	}
	return writeFrame(cc.netConn, &cc.writeMu, resp, DefaultControlFrameBytes, s.writeTimeout) == nil
}

func (s *Server) handleHealthPing(cc *clientConn, envID string, raw []byte) bool {
	if len(raw) > DefaultControlFrameBytes {
		return s.sendError(cc, envID, "frame_too_large", "health.ping exceeds 64 KiB control frame limit", nil, nil) == nil
	}
	var req HealthPingRequest
	if err := json.Unmarshal(raw, &req); err != nil {
		return s.sendError(cc, envID, "invalid_json", fmt.Sprintf("decode health.ping: %v", err), nil, nil) == nil
	}
	if req.ID == "" {
		return s.sendError(cc, envID, "invalid_request", "health.ping requires id", nil, nil) == nil
	}
	return writeFrame(cc.netConn, &cc.writeMu, HealthOKResponse{
		V:        ProtocolVersion,
		Type:     "health.ok",
		ID:       req.ID,
		OK:       true,
		PID:      os.Getpid(),
		UptimeMS: time.Since(s.startedAt).Milliseconds(),
	}, DefaultControlFrameBytes, s.writeTimeout) == nil
}

func (s *Server) handleToolsList(cc *clientConn, envID string, raw []byte) bool {
	if len(raw) > DefaultControlFrameBytes {
		return s.sendError(cc, envID, "frame_too_large", "tools.list exceeds 64 KiB control frame limit", nil, nil) == nil
	}
	var req ToolsListRequest
	if err := json.Unmarshal(raw, &req); err != nil {
		return s.sendError(cc, envID, "invalid_json", fmt.Sprintf("decode tools.list: %v", err), nil, nil) == nil
	}
	if req.ID == "" {
		return s.sendError(cc, envID, "invalid_request", "tools.list requires id", nil, nil) == nil
	}
	if s.draining.Load() {
		return s.sendError(cc, req.ID, "session_closing", "daemon is draining", boolPtr(true), nil) == nil
	}
	tools := s.catalog.Descriptors()
	if tools == nil {
		tools = []ToolDescriptor{}
	}
	err := writeFrame(cc.netConn, &cc.writeMu, ToolsListResponse{
		V:         ProtocolVersion,
		Type:      "tools.list.ok",
		ID:        req.ID,
		Namespace: s.catalog.Namespace(),
		Tools:     tools,
	}, DefaultToolFrameBytes, s.writeTimeout)
	return s.handleFrameWriteError(cc, req.ID, "tools.list response", err)
}

func (s *Server) handleToolsCancel(cc *clientConn, raw []byte) {
	if len(raw) > DefaultControlFrameBytes {
		return
	}
	var req ToolsCancelMessage
	if err := json.Unmarshal(raw, &req); err != nil || req.TargetID == "" {
		return
	}
	cc.inFlightMu.Lock()
	entry := cc.inFlight[req.TargetID]
	cc.inFlightMu.Unlock()
	if entry == nil {
		return
	}
	if req.Reason != "" {
		entry.reason.Store(req.Reason)
	}
	entry.cancelled.Store(true)
	entry.cancel()
}

func (s *Server) handleToolsCall(cc *clientConn, envID string, raw []byte) bool {
	var req ToolsCallRequest
	if err := json.Unmarshal(raw, &req); err != nil {
		return s.sendError(cc, envID, "invalid_json", fmt.Sprintf("decode tools.call: %v", err), nil, nil) == nil
	}
	if req.ID == "" {
		return s.sendError(cc, envID, "invalid_request", "tools.call requires id", nil, nil) == nil
	}
	if s.draining.Load() {
		return s.sendError(cc, req.ID, "session_closing", "daemon is draining", boolPtr(true), nil) == nil
	}
	if req.Name == "" {
		return s.sendError(cc, req.ID, "invalid_request", "tools.call requires name", nil, nil) == nil
	}
	if !validHarness(req.Context.Harness) {
		return s.sendError(cc, req.ID, "invalid_request", fmt.Sprintf("invalid harness %q", req.Context.Harness), nil, nil) == nil
	}
	if strings.TrimSpace(req.Context.SessionID) == "" {
		return s.sendError(cc, req.ID, "invalid_request", "tools.call requires context.session_id", nil, nil) == nil
	}
	if strings.TrimSpace(req.Context.CWD) == "" {
		return s.sendError(cc, req.ID, "invalid_request", "tools.call requires context.cwd", nil, nil) == nil
	}
	if req.Context.ClientPID != nil && *req.Context.ClientPID < 1 {
		return s.sendError(cc, req.ID, "invalid_request", "context.client_pid must be >= 1", nil, nil) == nil
	}
	if req.Context.DeadlineUnixMS != nil && *req.Context.DeadlineUnixMS < 0 {
		return s.sendError(cc, req.ID, "invalid_request", "context.deadline_unix_ms must be >= 0", nil, nil) == nil
	}
	trimmedArgs := bytes.TrimSpace(req.Arguments)
	if len(trimmedArgs) == 0 || trimmedArgs[0] != '{' {
		return s.sendError(cc, req.ID, "invalid_request", "tools.call requires arguments to be a JSON object", nil, nil) == nil
	}
	if !s.catalog.HasTool(req.Name) {
		return s.sendError(cc, req.ID, "unknown_tool", fmt.Sprintf("unknown tool %q", req.Name), nil, nil) == nil
	}

	var (
		callCtx        context.Context
		deadlineCancel context.CancelFunc
	)
	if req.Context.DeadlineUnixMS != nil && *req.Context.DeadlineUnixMS > 0 {
		callCtx, deadlineCancel = context.WithDeadline(cc.ctx, time.UnixMilli(*req.Context.DeadlineUnixMS))
	} else {
		callCtx, deadlineCancel = context.WithTimeout(cc.ctx, s.defaultTimeout)
	}
	callCtx, manualCancel := context.WithCancel(callCtx)

	entry := &inFlightCall{cancel: manualCancel}
	cc.inFlightMu.Lock()
	if s.draining.Load() {
		cc.inFlightMu.Unlock()
		manualCancel()
		deadlineCancel()
		return s.sendError(cc, req.ID, "session_closing", "daemon is draining", boolPtr(true), nil) == nil
	}
	if _, exists := cc.inFlight[req.ID]; exists {
		cc.inFlightMu.Unlock()
		manualCancel()
		deadlineCancel()
		return s.sendError(cc, req.ID, "invalid_request", fmt.Sprintf("duplicate in-flight request id %q", req.ID), nil, nil) == nil
	}
	cc.inFlight[req.ID] = entry
	cc.inFlightMu.Unlock()

	streamProgress := req.Context.StreamProgress == nil || *req.Context.StreamProgress

	cc.callsWG.Go(func() {
		start := time.Now()
		defer func() {
			manualCancel()
			deadlineCancel()
			cc.inFlightMu.Lock()
			delete(cc.inFlight, req.ID)
			remaining := len(cc.inFlight)
			cc.inFlightMu.Unlock()
			if remaining == 0 && s.draining.Load() {
				_ = cc.netConn.Close()
			}
		}()

		var (
			progressMu sync.Mutex
			finished   bool
			seq        int
		)
		progressFn := func(update ProgressUpdate) {
			if !streamProgress || callCtx.Err() != nil {
				return
			}
			progressMu.Lock()
			defer progressMu.Unlock()
			if finished || callCtx.Err() != nil {
				return
			}
			seq++
			err := writeFrame(cc.netConn, &cc.writeMu, ToolsProgressMessage{
				V:        ProtocolVersion,
				Type:     "tools.progress",
				ID:       req.ID,
				Seq:      seq,
				Message:  update.Message,
				Progress: update.Progress,
				Total:    update.Total,
				Content:  update.Content,
				Details:  update.Details,
			}, DefaultProgressFrameBytes, s.writeTimeout)
			if err != nil && !errors.Is(err, errFrameTooLarge) && !errors.Is(err, errFrameEncode) {
				cc.abort()
			}
		}

		var (
			outcome  CallOutcome
			panicVal any
		)
		if err := callCtx.Err(); err != nil {
			outcome = contextOutcome(entry, err)
		} else {
			outcome, panicVal = s.callCatalog(callCtx, req.Name, trimmedArgs, req.Context, progressFn)
			if panicVal == nil {
				if err := callCtx.Err(); err != nil {
					outcome = contextOutcome(entry, err)
				}
			}
		}

		if panicVal != nil {
			panicMsg := truncateMessage(fmt.Sprintf("%v", panicVal), maxErrorMessageBytes)
			slog.Error("toolserver: tool handler panicked", "tool", req.Name, "id", req.ID, "panic", panicMsg)
			if cc.ctx.Err() != nil {
				return
			}
			progressMu.Lock()
			finished = true
			progressMu.Unlock()
			if s.sendError(cc, req.ID, "internal_error", fmt.Sprintf("tool %q panicked: %s", req.Name, panicMsg), boolPtr(false), nil) != nil {
				cc.abort()
			}
			return
		}

		if cc.ctx.Err() != nil {
			return
		}

		progressMu.Lock()
		finished = true
		progressMu.Unlock()

		if outcome.Content == nil {
			outcome.Content = []ContentBlock{}
		}
		if outcome.IsError {
			if outcome.Error == nil {
				outcome.Error = &ToolError{Code: "tool_error", Message: "tool execution failed"}
			}
			if outcome.Error.Code == "" {
				outcome.Error.Code = "tool_error"
			}
			if outcome.Error.Message == "" {
				outcome.Error.Message = "tool execution failed"
			}
		} else {
			outcome.Error = nil
		}

		elapsedMS := float64(time.Since(start).Microseconds()) / 1000.0
		err := writeFrame(cc.netConn, &cc.writeMu, ToolsResultMessage{
			V:                 ProtocolVersion,
			Type:              "tools.result",
			ID:                req.ID,
			IsError:           outcome.IsError,
			Content:           outcome.Content,
			StructuredContent: outcome.StructuredContent,
			Details:           outcome.Details,
			Error:             outcome.Error,
			Terminate:         outcome.Terminate,
			Usage:             outcome.Usage,
			ElapsedMS:         elapsedMS,
		}, DefaultToolFrameBytes, s.writeTimeout)
		if !s.handleFrameWriteError(cc, req.ID, "tool result", err) {
			cc.abort()
		}
	})
	return true
}

func (s *Server) callCatalog(ctx context.Context, name string, args json.RawMessage, callCtx ToolCallContext, progress func(ProgressUpdate)) (outcome CallOutcome, panicVal any) {
	defer func() {
		if r := recover(); r != nil {
			panicVal = r
		}
	}()
	return s.catalog.Call(ctx, name, args, callCtx, progress), nil
}

func (s *Server) handleFrameWriteError(cc *clientConn, id, label string, err error) bool {
	if err == nil {
		return true
	}
	switch {
	case errors.Is(err, errFrameTooLarge):
		return s.sendError(cc, id, "frame_too_large", label+" exceeds maximum frame size", boolPtr(false), nil) == nil
	case errors.Is(err, errFrameEncode):
		return s.sendError(cc, id, "internal_error", fmt.Sprintf("encode %s: %v", label, err), boolPtr(false), nil) == nil
	default:
		return false
	}
}

func contextOutcome(entry *inFlightCall, err error) CallOutcome {
	if entry.cancelled.Load() {
		reason, _ := entry.reason.Load().(string)
		msg := "tool call cancelled"
		if reason != "" {
			msg = fmt.Sprintf("tool call cancelled: %s", reason)
		}
		return CallOutcome{
			IsError: true,
			Content: []ContentBlock{{Type: "text", Text: msg}},
			Error: &ToolError{
				Code:      "cancelled",
				Message:   msg,
				Retryable: boolPtr(false),
			},
		}
	}
	if errors.Is(err, context.DeadlineExceeded) {
		msg := "tool call timed out"
		return CallOutcome{
			IsError: true,
			Content: []ContentBlock{{Type: "text", Text: msg}},
			Error: &ToolError{
				Code:      "timeout",
				Message:   msg,
				Retryable: boolPtr(true),
			},
		}
	}
	msg := "tool call cancelled"
	return CallOutcome{
		IsError: true,
		Content: []ContentBlock{{Type: "text", Text: msg}},
		Error: &ToolError{
			Code:      "cancelled",
			Message:   msg,
			Retryable: boolPtr(false),
		},
	}
}

const maxErrorMessageBytes = 4096

func (s *Server) sendError(cc *clientConn, id, code, message string, retryable *bool, details map[string]any) error {
	return writeFrame(cc.netConn, &cc.writeMu, ErrorMessage{
		V:         ProtocolVersion,
		Type:      "error",
		ID:        id,
		Code:      code,
		Message:   truncateMessage(message, maxErrorMessageBytes),
		Retryable: retryable,
		Details:   details,
	}, DefaultControlFrameBytes, s.writeTimeout)
}

func truncateMessage(s string, maxBytes int) string {
	if len(s) <= maxBytes {
		return s
	}
	for maxBytes > 0 && !utf8.RuneStart(s[maxBytes]) {
		maxBytes--
	}
	return s[:maxBytes] + "..."
}
