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
	"net/url"
	"os"
	"strings"
	"time"
)

const (
	// CursorCloudSteerSinkName is the Name returned by CursorCloudSteerSink.
	CursorCloudSteerSinkName = "cursor-cloud-steer"

	// DefaultCursorAgentSocket is the Unix domain socket exposed inside Cursor
	// Cloud Agent VMs for agent metadata queries.
	DefaultCursorAgentSocket = "/run/cursor/api.sock"
	// CursorAgentSocketEnv names the environment variable pointing at the Cursor
	// Cloud Agent metadata socket.
	CursorAgentSocketEnv = "CURSOR_AGENT_SOCKET"
	// CursorAPIKeyEnv names the environment variable holding the Cursor Cloud API key.
	CursorAPIKeyEnv = "CURSOR_API_KEY"
	// CursorAPIBaseURLEnv overrides DefaultCursorAPIBaseURL when set.
	CursorAPIBaseURLEnv = "CURSOR_API_BASE_URL"
	// DefaultCursorAPIBaseURL is the default Cursor Cloud Agents API base URL.
	DefaultCursorAPIBaseURL = "https://api.cursor.com"

	// DeliverySteer is the Cursor Cloud Agents API delivery mode that injects a
	// prompt into the running turn (or queues it if no turn is active).
	DeliverySteer = "steer"

	cursorAgentIDPath    = "/v1/meta-data/agent/id"
	defaultCloudTimeout  = 30 * time.Second
	maxMetadataBodyBytes = 4096
	maxErrorBodyBytes    = 16384
)

// CursorCloudSteerConfig configures a CursorCloudSteerSink.
type CursorCloudSteerConfig struct {
	// AgentID is the target Cursor Cloud Agent bcId (for example "bc-...").
	// When empty, NewCursorCloudSteerSink queries SocketPath (or
	// $CURSOR_AGENT_SOCKET, defaulting to DefaultCursorAgentSocket) at
	// GET /v1/meta-data/agent/id.
	AgentID string
	// SocketPath overrides the Unix domain socket queried when AgentID is empty.
	SocketPath string
	// APIKey authenticates POST /v1/agents/{bcId}/runs via Bearer auth. When
	// empty, NewCursorCloudSteerSink reads $CURSOR_API_KEY and fails if unset.
	APIKey string
	// BaseURL overrides DefaultCursorAPIBaseURL. When empty, $CURSOR_API_BASE_URL
	// is checked before DefaultCursorAPIBaseURL.
	BaseURL string
	// HTTPClient overrides the HTTP client used for Cloud API calls. When nil,
	// a default client with a 30s timeout is used.
	HTTPClient *http.Client
	// Filter, when non-nil, selects which events trigger a Cloud API steer call
	// (for example submit and actionable feedback events). Events where Filter
	// returns false succeed as a no-op.
	Filter func(ev Event) bool
	// FormatPrompt formats an event into prompt.text. When nil,
	// DefaultSteerPrompt is used.
	FormatPrompt func(ev Event) string
	// OnDelivered, when non-nil, is invoked after each accepted steer call.
	OnDelivered func(ev Event, res SteerResult)
}

// SteerResult is the decoded response from POST /v1/agents/{bcId}/runs with
// delivery: "steer".
type SteerResult struct {
	Delivery string `json:"delivery"`
	RunID    string `json:"runId,omitempty"`
}

// CursorCloudError represents a non-2xx response from the Cursor Cloud Agents API.
type CursorCloudError struct {
	StatusCode int
	Code       string
	Message    string
	RetryAfter string
}

func (e *CursorCloudError) Error() string {
	if e.Code != "" {
		return fmt.Sprintf("cursor cloud api %d (%s): %s", e.StatusCode, e.Code, e.Message)
	}
	return fmt.Sprintf("cursor cloud api %d: %s", e.StatusCode, e.Message)
}

type steerPrompt struct {
	Text string `json:"text"`
}

// steerRequest carries ONLY prompt and delivery: "steer". The Cursor Cloud
// Agents API rejects any additional top-level field with 400 validation_error.
type steerRequest struct {
	Prompt   steerPrompt `json:"prompt"`
	Delivery string      `json:"delivery"`
}

// CursorCloudSteerSink delivers actionable subject events into a running Cursor
// Cloud Agent via POST /v1/agents/{bcId}/runs with delivery: "steer".
type CursorCloudSteerSink struct {
	agentID      string
	apiKey       string
	baseURL      string
	client       *http.Client
	filter       func(ev Event) bool
	formatPrompt func(ev Event) string
	onDelivered  func(ev Event, res SteerResult)
}

// ReadCursorAgentID queries GET /v1/meta-data/agent/id over the Cursor Cloud
// Agent metadata Unix socket. When socketPath is empty, it checks
// $CURSOR_AGENT_SOCKET and falls back to DefaultCursorAgentSocket.
func ReadCursorAgentID(ctx context.Context, socketPath string) (string, error) {
	resolved := strings.TrimSpace(socketPath)
	if resolved == "" {
		resolved = strings.TrimSpace(os.Getenv(CursorAgentSocketEnv))
	}
	if resolved == "" {
		resolved = DefaultCursorAgentSocket
	}
	dialer := &net.Dialer{Timeout: 5 * time.Second}
	transport := &http.Transport{
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			return dialer.DialContext(ctx, "unix", resolved)
		},
		DisableKeepAlives: true,
	}
	defer transport.CloseIdleConnections()

	client := &http.Client{Transport: transport}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://localhost"+cursorAgentIDPath, http.NoBody)
	if err != nil {
		return "", fmt.Errorf("build cursor agent id request: %w", err)
	}
	resp, err := client.Do(req)
	if err != nil {
		return "", fmt.Errorf("query cursor agent socket %s: %w", resolved, err)
	}
	defer func() { _ = resp.Body.Close() }()

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxMetadataBodyBytes))
	if err != nil {
		return "", fmt.Errorf("read cursor agent id response: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("cursor agent socket %s returned %d: %s", resolved, resp.StatusCode, strings.TrimSpace(string(body)))
	}
	id := strings.TrimSpace(string(body))
	if id == "" {
		return "", fmt.Errorf("cursor agent socket %s returned empty agent id", resolved)
	}
	return id, nil
}

// NewCursorCloudSteerSink resolves the target agent bcId and API credentials
// and returns a ready CursorCloudSteerSink. Missing credentials or an
// unresolvable agent ID fail immediately at construction.
func NewCursorCloudSteerSink(ctx context.Context, cfg CursorCloudSteerConfig) (*CursorCloudSteerSink, error) {
	apiKey := strings.TrimSpace(cfg.APIKey)
	if apiKey == "" {
		apiKey = strings.TrimSpace(os.Getenv(CursorAPIKeyEnv))
	}
	if apiKey == "" {
		return nil, fmt.Errorf("cursor-cloud-steer: %s is required", CursorAPIKeyEnv)
	}

	agentID := strings.TrimSpace(cfg.AgentID)
	if agentID == "" {
		id, err := ReadCursorAgentID(ctx, cfg.SocketPath)
		if err != nil {
			return nil, fmt.Errorf("cursor-cloud-steer: resolve agent id: %w", err)
		}
		agentID = id
	}

	baseURL := strings.TrimSpace(cfg.BaseURL)
	if baseURL == "" {
		baseURL = strings.TrimSpace(os.Getenv(CursorAPIBaseURLEnv))
	}
	if baseURL == "" {
		baseURL = DefaultCursorAPIBaseURL
	}
	baseURL = strings.TrimRight(baseURL, "/")

	client := cfg.HTTPClient
	if client == nil {
		client = &http.Client{Timeout: defaultCloudTimeout}
	}

	formatPrompt := cfg.FormatPrompt
	if formatPrompt == nil {
		formatPrompt = DefaultSteerPrompt
	}

	return &CursorCloudSteerSink{
		agentID:      agentID,
		apiKey:       apiKey,
		baseURL:      baseURL,
		client:       client,
		filter:       cfg.Filter,
		formatPrompt: formatPrompt,
		onDelivered:  cfg.OnDelivered,
	}, nil
}

// Name returns CursorCloudSteerSinkName.
func (s *CursorCloudSteerSink) Name() string { return CursorCloudSteerSinkName }

// AgentID returns the resolved Cursor Cloud Agent bcId.
func (s *CursorCloudSteerSink) AgentID() string { return s.agentID }

// DefaultSteerPrompt formats an Event into a concise steer prompt naming the
// subject, event type, sequence, and JSON payload.
func DefaultSteerPrompt(ev Event) string {
	return fmt.Sprintf("[cc-interact %s seq=%d subject=%s]\n%s", ev.Type, ev.Seq, ev.SubjectID, ev.Data)
}

// Deliver posts ev to POST /v1/agents/{bcId}/runs with delivery: "steer".
// Events excluded by CursorCloudSteerConfig.Filter succeed without calling the API.
func (s *CursorCloudSteerSink) Deliver(ctx context.Context, ev Event) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.filter != nil && !s.filter(ev) {
		return nil
	}
	text := strings.TrimSpace(s.formatPrompt(ev))
	if text == "" {
		return errors.New("cursor-cloud-steer: empty steer prompt")
	}

	payload, err := json.Marshal(steerRequest{
		Prompt:   steerPrompt{Text: text},
		Delivery: DeliverySteer,
	})
	if err != nil {
		return fmt.Errorf("cursor-cloud-steer: encode request: %w", err)
	}

	endpoint := fmt.Sprintf("%s/v1/agents/%s/runs", s.baseURL, url.PathEscape(s.agentID))
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(payload))
	if err != nil {
		return fmt.Errorf("cursor-cloud-steer: build request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	req.Header.Set("Authorization", "Bearer "+s.apiKey)

	resp, err := s.client.Do(req)
	if err != nil {
		return fmt.Errorf("cursor-cloud-steer: post run: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		body, err := io.ReadAll(io.LimitReader(resp.Body, maxErrorBodyBytes))
		if err != nil {
			return fmt.Errorf("cursor-cloud-steer: read response: %w", err)
		}
		var res SteerResult
		if len(bytes.TrimSpace(body)) > 0 {
			if err := json.Unmarshal(body, &res); err != nil {
				return fmt.Errorf("cursor-cloud-steer: decode response: %w", err)
			}
		}
		if s.onDelivered != nil {
			s.onDelivered(ev, res)
		}
		return nil
	}

	return parseCloudError(resp)
}

func parseCloudError(resp *http.Response) error {
	body, _ := io.ReadAll(io.LimitReader(resp.Body, maxErrorBodyBytes))
	var envelope struct {
		Error struct {
			Code    string `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}
	apiErr := &CursorCloudError{
		StatusCode: resp.StatusCode,
		RetryAfter: resp.Header.Get("Retry-After"),
	}
	if err := json.Unmarshal(body, &envelope); err == nil && (envelope.Error.Code != "" || envelope.Error.Message != "") {
		apiErr.Code = envelope.Error.Code
		apiErr.Message = envelope.Error.Message
	} else {
		msg := strings.TrimSpace(string(body))
		if msg == "" {
			msg = http.StatusText(resp.StatusCode)
		}
		apiErr.Message = msg
	}
	return apiErr
}
