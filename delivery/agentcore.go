package delivery

import (
	"bufio"
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/yasyf/cc-interact/procs"
)

const (
	AgentCoreSinkName       = "agent-core"
	AgentCoreSessionsDirEnv = "AGENT_CORE_SESSIONS_DIR"

	ProtocolVersion      = 1
	MaxDeliverFrameBytes = 256 * 1024
	MaxControlFrameBytes = 64 * 1024
	MaxSocketPathBytes   = 103

	DefaultDialTimeout    = 5 * time.Second
	DefaultDeliverTimeout = 10 * time.Second
	DefaultPingTimeout    = 5 * time.Second

	DeliverAuto     = "auto"
	DeliverSteer    = "steer"
	DeliverFollowUp = "follow_up"
	DeliverNextTurn = "next_turn"
)

var frameSeq atomic.Uint64

func nextFrameID(prefix string) string {
	return prefix + "-" + strconv.FormatUint(frameSeq.Add(1), 10)
}

type SessionEntry struct {
	V              int            `json:"v"`
	ID             string         `json:"id"`
	Harness        string         `json:"harness"`
	PID            int            `json:"pid"`
	PIDStartedMs   int64          `json:"pid_started_ms,omitempty"`
	Cwd            string         `json:"cwd"`
	SessionFile    *string        `json:"session_file"`
	DeliverSocket  *string        `json:"deliver_socket"`
	RPCSocket      *string        `json:"rpc_socket,omitempty"`
	StartedAt      string         `json:"started_at"`
	UpdatedAt      string         `json:"updated_at,omitempty"`
	HarnessVersion string         `json:"harness_version,omitempty"`
	Name           string         `json:"name,omitempty"`
	Status         string         `json:"status,omitempty"`
	Meta           map[string]any `json:"meta,omitempty"`
}

func (e SessionEntry) DeliverSocketPath() string {
	if e.DeliverSocket == nil {
		return ""
	}
	return strings.TrimSpace(*e.DeliverSocket)
}

func (e SessionEntry) Alive() bool {
	if e.V != ProtocolVersion || e.ID == "" || e.PID <= 0 {
		return false
	}
	return PIDAlive(e.PID, e.PIDStartedMs, e.StartedAt)
}

func PIDAlive(pid int, pidStartedMs int64, startedAt string) bool {
	if pid <= 0 {
		return false
	}
	created, err := procs.StartTime(pid)
	if err != nil {
		return false
	}
	if pidStartedMs > 0 {
		diff := created - pidStartedMs
		return diff >= -2000 && diff <= 2000
	}
	t, err := time.Parse(time.RFC3339Nano, startedAt)
	if err != nil {
		return false
	}
	return created <= t.UnixMilli()+2000
}

type MessageDeliver struct {
	V              int               `json:"v"`
	Type           string            `json:"type"`
	ID             string            `json:"id"`
	Source         string            `json:"source"`
	Content        string            `json:"content"`
	DeliverAs      string            `json:"deliver_as,omitempty"`
	SubjectID      string            `json:"subject_id,omitempty"`
	Seq            *int64            `json:"seq,omitempty"`
	EventType      string            `json:"event_type,omitempty"`
	Meta           map[string]string `json:"meta,omitempty"`
	SessionID      string            `json:"session_id,omitempty"`
	DeadlineUnixMs int64             `json:"deadline_unix_ms,omitempty"`
}

type MessageAck struct {
	V            int    `json:"v"`
	Type         string `json:"type"`
	ID           string `json:"id"`
	OK           bool   `json:"ok"`
	DeliveredAs  string `json:"delivered_as"`
	Idle         bool   `json:"idle"`
	SessionID    string `json:"session_id"`
	ReceivedAtMs int64  `json:"received_at_ms"`
	Duplicate    bool   `json:"duplicate,omitempty"`
}

type HealthPing struct {
	V    int    `json:"v"`
	Type string `json:"type"`
	ID   string `json:"id"`
}

type HealthOK struct {
	V         int    `json:"v"`
	Type      string `json:"type"`
	ID        string `json:"id"`
	OK        bool   `json:"ok"`
	PID       int    `json:"pid,omitempty"`
	SessionID string `json:"session_id,omitempty"`
	Harness   string `json:"harness,omitempty"`
	Idle      *bool  `json:"idle,omitempty"`
	UptimeMs  int64  `json:"uptime_ms,omitempty"`
}

type ProtocolError struct {
	V         int            `json:"v"`
	Type      string         `json:"type"`
	ID        string         `json:"id,omitempty"`
	Code      string         `json:"code"`
	Message   string         `json:"message"`
	Retryable bool           `json:"retryable,omitempty"`
	Details   map[string]any `json:"details,omitempty"`
}

func (e *ProtocolError) Error() string {
	return fmt.Sprintf("agent-core %s: %s", e.Code, e.Message)
}

type frameHeader struct {
	V    int    `json:"v"`
	Type string `json:"type"`
}

func SanitizeSessionID(id string) string {
	if id == "" {
		return "_"
	}
	var b strings.Builder
	b.Grow(len(id))
	for i := range len(id) {
		c := id[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '.' || c == '_' || c == '-' {
			b.WriteByte(c)
		} else {
			b.WriteByte('_')
		}
	}
	out := b.String()
	if out == "." || out == ".." {
		return "_"
	}
	return out
}

func AgentCoreSessionsDir() (string, error) {
	if dir := strings.TrimSpace(os.Getenv(AgentCoreSessionsDirEnv)); dir != "" {
		return dir, nil
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return "", fmt.Errorf("agent-core sessions dir: %w", err)
	}
	return filepath.Join(home, ".local", "state", "agent-core", "sessions"), nil
}

func LookupSession(dir, sessionID string) (SessionEntry, bool, error) {
	if strings.TrimSpace(sessionID) == "" {
		return SessionEntry{}, false, nil
	}
	if dir == "" {
		var err error
		dir, err = AgentCoreSessionsDir()
		if err != nil {
			return SessionEntry{}, false, err
		}
	}
	path := filepath.Join(dir, SanitizeSessionID(sessionID)+".json")
	raw, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return SessionEntry{}, false, nil
	}
	if err != nil {
		return SessionEntry{}, false, fmt.Errorf("read session registry %s: %w", path, err)
	}
	var entry SessionEntry
	if err := json.Unmarshal(raw, &entry); err != nil {
		return SessionEntry{}, false, fmt.Errorf("decode session registry %s: %w", path, err)
	}
	if entry.V != ProtocolVersion || entry.ID == "" {
		return SessionEntry{}, false, fmt.Errorf("invalid session registry %s: v=%d id=%q", path, entry.V, entry.ID)
	}
	return entry, true, nil
}

func HealthPingSocket(ctx context.Context, socketPath string) (HealthOK, error) {
	if len(socketPath) == 0 || len(socketPath) > MaxSocketPathBytes {
		return HealthOK{}, fmt.Errorf("agent-core: invalid socket path length %d", len(socketPath))
	}
	req := HealthPing{
		V:    ProtocolVersion,
		Type: "health.ping",
		ID:   nextFrameID("ping"),
	}
	raw, err := roundTripFrame(ctx, socketPath, DefaultDialTimeout, DefaultPingTimeout, req, MaxControlFrameBytes, MaxControlFrameBytes)
	if err != nil {
		return HealthOK{}, err
	}
	var hdr frameHeader
	if err := json.Unmarshal(raw, &hdr); err != nil {
		return HealthOK{}, fmt.Errorf("decode health response: %w", err)
	}
	if hdr.Type == "error" {
		var pe ProtocolError
		if err := json.Unmarshal(raw, &pe); err != nil {
			return HealthOK{}, fmt.Errorf("decode protocol error: %w", err)
		}
		return HealthOK{}, &pe
	}
	if hdr.V != ProtocolVersion || hdr.Type != "health.ok" {
		return HealthOK{}, fmt.Errorf("unexpected health response: v=%d type=%q", hdr.V, hdr.Type)
	}
	var resp HealthOK
	if err := json.Unmarshal(raw, &resp); err != nil {
		return HealthOK{}, fmt.Errorf("decode health.ok: %w", err)
	}
	if !resp.OK || resp.ID != req.ID {
		return HealthOK{}, fmt.Errorf("invalid health.ok: id=%q want=%q ok=%v", resp.ID, req.ID, resp.OK)
	}
	return resp, nil
}

type AgentCoreConfig struct {
	Source         string
	SessionID      string
	SessionsDir    string
	SocketPath     string
	DeliverAs      string
	DialTimeout    time.Duration
	DeliverTimeout time.Duration
}

type AgentCoreSink struct {
	source         string
	sessionID      string
	sessionsDir    string
	socketPath     string
	deliverAs      string
	dialTimeout    time.Duration
	deliverTimeout time.Duration
}

func NewAgentCoreSink(cfg AgentCoreConfig) (*AgentCoreSink, error) {
	source := strings.TrimSpace(cfg.Source)
	if source == "" {
		return nil, errors.New("agent-core sink: Source is required")
	}
	sessionID := strings.TrimSpace(cfg.SessionID)
	socketPath := strings.TrimSpace(cfg.SocketPath)
	if sessionID == "" && socketPath == "" {
		return nil, errors.New("agent-core sink: SessionID or SocketPath is required")
	}
	if socketPath != "" && len(socketPath) > MaxSocketPathBytes {
		return nil, fmt.Errorf("agent-core sink: SocketPath exceeds %d bytes", MaxSocketPathBytes)
	}
	return &AgentCoreSink{
		source:         source,
		sessionID:      sessionID,
		sessionsDir:    strings.TrimSpace(cfg.SessionsDir),
		socketPath:     socketPath,
		deliverAs:      cmp.Or(strings.TrimSpace(cfg.DeliverAs), DeliverAuto),
		dialTimeout:    cmp.Or(cfg.DialTimeout, DefaultDialTimeout),
		deliverTimeout: cmp.Or(cfg.DeliverTimeout, DefaultDeliverTimeout),
	}, nil
}

func (s *AgentCoreSink) Name() string { return AgentCoreSinkName }

func (s *AgentCoreSink) Ready() bool { return true }

func (s *AgentCoreSink) Deliver(ctx context.Context, ev Event) error {
	req := MessageDeliver{
		Source:    s.source,
		Content:   ev.Data,
		DeliverAs: s.deliverAs,
		SubjectID: ev.SubjectID,
		EventType: ev.Type,
		SessionID: s.sessionID,
	}
	if ev.Seq > 0 {
		seq := ev.Seq
		req.Seq = &seq
	}
	if ev.Type != "" {
		req.Meta = map[string]string{"type": ev.Type}
	}
	_, err := s.DeliverRaw(ctx, req)
	return err
}

func (s *AgentCoreSink) DeliverRaw(ctx context.Context, req MessageDeliver) (MessageAck, error) {
	sessionID := cmp.Or(strings.TrimSpace(req.SessionID), s.sessionID)
	socketPath := s.socketPath
	if socketPath == "" {
		entry, ok, err := LookupSession(s.sessionsDir, sessionID)
		if err != nil {
			return MessageAck{}, err
		}
		if !ok {
			return MessageAck{}, fmt.Errorf("agent-core sink: session %q not found in registry", sessionID)
		}
		if !entry.Alive() {
			return MessageAck{}, fmt.Errorf("agent-core sink: session %q pid %d is not live", sessionID, entry.PID)
		}
		socketPath = entry.DeliverSocketPath()
		if socketPath == "" {
			return MessageAck{}, fmt.Errorf("agent-core sink: session %q has no deliver_socket", sessionID)
		}
	}
	if len(socketPath) > MaxSocketPathBytes {
		return MessageAck{}, fmt.Errorf("agent-core sink: deliver_socket exceeds %d bytes", MaxSocketPathBytes)
	}
	req.V = ProtocolVersion
	req.Type = "message.deliver"
	req.ID = cmp.Or(strings.TrimSpace(req.ID), nextFrameID("del"))
	req.Source = cmp.Or(strings.TrimSpace(req.Source), s.source)
	req.DeliverAs = cmp.Or(strings.TrimSpace(req.DeliverAs), s.deliverAs, DeliverAuto)
	req.SessionID = sessionID
	deadline := effectiveDeadline(ctx, s.deliverTimeout)
	if req.DeadlineUnixMs == 0 {
		req.DeadlineUnixMs = deadline.UnixMilli()
	}
	raw, err := roundTripFrame(ctx, socketPath, s.dialTimeout, time.Until(deadline), req, MaxDeliverFrameBytes, MaxControlFrameBytes)
	if err != nil {
		return MessageAck{}, err
	}
	var hdr frameHeader
	if err := json.Unmarshal(raw, &hdr); err != nil {
		return MessageAck{}, fmt.Errorf("decode delivery response: %w", err)
	}
	if hdr.Type == "error" {
		var pe ProtocolError
		if err := json.Unmarshal(raw, &pe); err != nil {
			return MessageAck{}, fmt.Errorf("decode protocol error: %w", err)
		}
		return MessageAck{}, &pe
	}
	if hdr.V != ProtocolVersion || hdr.Type != "message.ack" {
		return MessageAck{}, fmt.Errorf("unexpected delivery response: v=%d type=%q", hdr.V, hdr.Type)
	}
	var ack MessageAck
	if err := json.Unmarshal(raw, &ack); err != nil {
		return MessageAck{}, fmt.Errorf("decode message.ack: %w", err)
	}
	if !ack.OK || ack.ID != req.ID {
		return MessageAck{}, fmt.Errorf("invalid message.ack: id=%q want=%q ok=%v", ack.ID, req.ID, ack.OK)
	}
	if ack.SessionID == "" || (req.SessionID != "" && ack.SessionID != req.SessionID) {
		return MessageAck{}, fmt.Errorf("message.ack session mismatch: got=%q want=%q", ack.SessionID, req.SessionID)
	}
	switch ack.DeliveredAs {
	case DeliverSteer, DeliverFollowUp, DeliverNextTurn:
	default:
		return MessageAck{}, fmt.Errorf("invalid message.ack delivered_as %q", ack.DeliveredAs)
	}
	return ack, nil
}

func effectiveDeadline(ctx context.Context, timeout time.Duration) time.Time {
	deadline := time.Now().Add(timeout)
	if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
		return d
	}
	return deadline
}

func roundTripFrame(ctx context.Context, socketPath string, dialTimeout, reqTimeout time.Duration, req any, maxReqBytes, maxRespBytes int) ([]byte, error) {
	if reqTimeout <= 0 {
		return nil, context.DeadlineExceeded
	}
	deadline := effectiveDeadline(ctx, reqTimeout)
	dialer := net.Dialer{Timeout: dialTimeout}
	conn, err := dialer.DialContext(ctx, "unix", socketPath)
	if err != nil {
		return nil, fmt.Errorf("dial %s: %w", socketPath, err)
	}
	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer func() {
		stop()
		_ = conn.Close()
	}()
	if err := conn.SetDeadline(deadline); err != nil {
		return nil, err
	}
	if err := writeNDJSONFrame(conn, req, maxReqBytes); err != nil {
		return nil, err
	}
	return readNDJSONFrame(bufio.NewReaderSize(conn, 4096), maxRespBytes)
}

func writeNDJSONFrame(conn net.Conn, v any, maxBytes int) error {
	raw, err := json.Marshal(v)
	if err != nil {
		return fmt.Errorf("encode frame: %w", err)
	}
	if len(raw)+1 > maxBytes {
		return fmt.Errorf("agent-core: outgoing frame %d bytes exceeds %d", len(raw)+1, maxBytes)
	}
	raw = append(raw, '\n')
	for len(raw) > 0 {
		n, err := conn.Write(raw)
		if err != nil {
			return fmt.Errorf("write frame: %w", err)
		}
		raw = raw[n:]
	}
	return nil
}

func readNDJSONFrame(r *bufio.Reader, maxBytes int) ([]byte, error) {
	for {
		var line []byte
		for {
			chunk, err := r.ReadSlice('\n')
			if len(line)+len(chunk) > maxBytes {
				return nil, fmt.Errorf("agent-core: incoming frame exceeds %d bytes", maxBytes)
			}
			line = append(line, chunk...)
			if errors.Is(err, bufio.ErrBufferFull) {
				continue
			}
			if err != nil {
				return nil, fmt.Errorf("read frame: %w", err)
			}
			break
		}
		line = line[:len(line)-1]
		if len(line) > 0 && line[len(line)-1] == '\r' {
			line = line[:len(line)-1]
		}
		if len(bytes.TrimSpace(line)) == 0 {
			continue
		}
		return line, nil
	}
}
