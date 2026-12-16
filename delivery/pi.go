package delivery

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"
)

const (
	PiChannelSinkName  = "pi-channel"
	PiChannelSocketEnv = "PI_CHANNEL_SOCKET"
	PiSessionsDirEnv   = "PI_CC_SESSIONS_DIR"

	PiDeliverAuto     = "auto"
	PiDeliverSteer    = "steer"
	PiDeliverFollowUp = "followUp"
	PiDeliverNextTurn = "nextTurn"

	piDeliverPath        = "/deliver"
	defaultPiDialTimeout = 5 * time.Second
	defaultPiTimeout     = 10 * time.Second
	maxPiBodyBytes       = 16384
)

type PiChannelConfig struct {
	Source        string
	SocketPath    string
	SessionID     string
	SessionsDir   string
	DeliverAs     string
	Filter        func(ev Event) bool
	FormatContent func(ev Event) string
	Meta          func(ev Event) map[string]string
	HTTPClient    *http.Client
	OnDelivered   func(ev Event, res PiDeliveryResult)
}

type PiDeliveryRequest struct {
	Source    string            `json:"source"`
	SubjectID string            `json:"subject_id,omitempty"`
	Seq       int64             `json:"seq,omitempty"`
	Type      string            `json:"type,omitempty"`
	Content   string            `json:"content"`
	Meta      map[string]string `json:"meta,omitempty"`
	DeliverAs string            `json:"deliver_as,omitempty"`
}

type PiDeliveryResult struct {
	OK           bool   `json:"ok"`
	DeliveredAs  string `json:"delivered_as"`
	Idle         bool   `json:"idle"`
	SessionID    string `json:"session_id"`
	ReceivedAtMs int64  `json:"received_at_ms,omitempty"`
	Error        string `json:"error,omitempty"`
}

type PiChannelSink struct {
	source        string
	socketPath    string
	deliverAs     string
	client        *http.Client
	filter        func(ev Event) bool
	formatContent func(ev Event) string
	meta          func(ev Event) map[string]string
	onDelivered   func(ev Event, res PiDeliveryResult)
}

type piSessionRecord struct {
	ChannelSocket string `json:"channel_socket"`
}

func PiSessionsDir(override string) (string, error) {
	if s := strings.TrimSpace(override); s != "" {
		return s, nil
	}
	if s := strings.TrimSpace(os.Getenv(PiSessionsDirEnv)); s != "" {
		return s, nil
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return "", fmt.Errorf("pi-channel: resolve home: %w", err)
	}
	return filepath.Join(home, ".local", "state", "pi-cc", "sessions"), nil
}

func ResolvePiChannelSocket(socketPath, sessionID, sessionsDir string) (string, error) {
	if s := strings.TrimSpace(socketPath); s != "" {
		return s, nil
	}
	if s := strings.TrimSpace(os.Getenv(PiChannelSocketEnv)); s != "" {
		return s, nil
	}
	sid := strings.TrimSpace(sessionID)
	if sid == "" {
		sid = strings.TrimSpace(os.Getenv(PiSessionEnv))
	}
	if sid == "" {
		return "", fmt.Errorf("pi-channel: neither %s nor %s is set", PiChannelSocketEnv, PiSessionEnv)
	}
	dir, err := PiSessionsDir(sessionsDir)
	if err != nil {
		return "", err
	}
	raw, err := os.ReadFile(filepath.Join(dir, sid+".json"))
	if err == nil {
		var rec piSessionRecord
		if err := json.Unmarshal(raw, &rec); err != nil {
			return "", fmt.Errorf("pi-channel: decode session %s: %w", sid, err)
		}
		if s := strings.TrimSpace(rec.ChannelSocket); s != "" {
			return s, nil
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return "", fmt.Errorf("pi-channel: read session %s: %w", sid, err)
	}
	return filepath.Join(dir, sid+".sock"), nil
}

func NewPiChannelSink(cfg PiChannelConfig) (*PiChannelSink, error) {
	sock, err := ResolvePiChannelSocket(cfg.SocketPath, cfg.SessionID, cfg.SessionsDir)
	if err != nil {
		return nil, err
	}
	client := cfg.HTTPClient
	if client == nil {
		dialer := &net.Dialer{Timeout: defaultPiDialTimeout}
		transport := &http.Transport{
			DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
				return dialer.DialContext(ctx, "unix", sock)
			},
			DisableKeepAlives: true,
		}
		client = &http.Client{Transport: transport, Timeout: defaultPiTimeout}
	}
	source := strings.TrimSpace(cfg.Source)
	if source == "" {
		source = "cc-interact"
	}
	deliverAs := strings.TrimSpace(cfg.DeliverAs)
	if deliverAs == "" {
		deliverAs = PiDeliverAuto
	}
	return &PiChannelSink{
		source:        source,
		socketPath:    sock,
		deliverAs:     deliverAs,
		client:        client,
		filter:        cfg.Filter,
		formatContent: cfg.FormatContent,
		meta:          cfg.Meta,
		onDelivered:   cfg.OnDelivered,
	}, nil
}

func (s *PiChannelSink) Name() string       { return PiChannelSinkName }
func (s *PiChannelSink) SocketPath() string { return s.socketPath }

func (s *PiChannelSink) Deliver(ctx context.Context, ev Event) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.filter != nil && !s.filter(ev) {
		return nil
	}
	content := ev.Data
	if s.formatContent != nil {
		content = s.formatContent(ev)
	}
	var meta map[string]string
	if s.meta != nil {
		meta = s.meta(ev)
	} else {
		meta = map[string]string{
			"type":       ev.Type,
			"subject_id": ev.SubjectID,
		}
	}
	res, err := s.DeliverRaw(ctx, PiDeliveryRequest{
		Source:    s.source,
		SubjectID: ev.SubjectID,
		Seq:       ev.Seq,
		Type:      ev.Type,
		Content:   content,
		Meta:      meta,
		DeliverAs: s.deliverAs,
	})
	if err != nil {
		return err
	}
	if s.onDelivered != nil {
		s.onDelivered(ev, res)
	}
	return nil
}

func (s *PiChannelSink) DeliverRaw(ctx context.Context, reqBody PiDeliveryRequest) (PiDeliveryResult, error) {
	if err := ctx.Err(); err != nil {
		return PiDeliveryResult{}, err
	}
	if reqBody.Source == "" {
		reqBody.Source = s.source
	}
	if reqBody.DeliverAs == "" {
		reqBody.DeliverAs = s.deliverAs
	}
	payload, err := json.Marshal(reqBody)
	if err != nil {
		return PiDeliveryResult{}, fmt.Errorf("pi-channel: encode request: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://localhost"+piDeliverPath, bytes.NewReader(payload))
	if err != nil {
		return PiDeliveryResult{}, fmt.Errorf("pi-channel: build request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")

	resp, err := s.client.Do(req)
	if err != nil {
		return PiDeliveryResult{}, fmt.Errorf("pi-channel: post %s: %w", s.socketPath, err)
	}
	defer func() { _ = resp.Body.Close() }()

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxPiBodyBytes))
	if err != nil {
		return PiDeliveryResult{}, fmt.Errorf("pi-channel: read response: %w", err)
	}
	var res PiDeliveryResult
	if len(bytes.TrimSpace(body)) > 0 {
		if err := json.Unmarshal(body, &res); err != nil {
			if resp.StatusCode != http.StatusOK {
				return PiDeliveryResult{}, fmt.Errorf("pi-channel: status %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
			}
			return PiDeliveryResult{}, fmt.Errorf("pi-channel: decode response: %w", err)
		}
	}
	if resp.StatusCode != http.StatusOK || !res.OK {
		msg := strings.TrimSpace(res.Error)
		if msg == "" {
			msg = strings.TrimSpace(string(body))
		}
		if msg == "" {
			msg = http.StatusText(resp.StatusCode)
		}
		return res, fmt.Errorf("pi-channel: status %d: %s", resp.StatusCode, msg)
	}
	return res, nil
}
