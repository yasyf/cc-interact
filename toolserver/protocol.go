package toolserver

import (
	"context"
	"encoding/json"
	"path/filepath"
	"time"
)

const (
	ProtocolVersion           = 1
	MaxSocketPathBytes        = 103
	ToolsDirEnv               = "AGENT_CORE_TOOLS_DIR"
	DefaultToolFrameBytes     = 32 * 1024 * 1024
	DefaultProgressFrameBytes = 1 * 1024 * 1024
	DefaultControlFrameBytes  = 64 * 1024
	DefaultTimeoutMS          = 120_000
	DefaultTimeout            = time.Duration(DefaultTimeoutMS) * time.Millisecond
	DefaultWriteTimeout       = 5 * time.Second
	DefaultBroadcastTimeout   = 2 * time.Second
	DefaultDrainTimeout       = 1500 * time.Millisecond
)

// Tool is one MCP tool specification and handler served over either stdio MCP
// or the Agent Core Protocol v1 tool server.
type Tool struct {
	Name        string
	Description string
	InputSchema map[string]any
	Annotations map[string]any
	Meta        map[string]any
	Handler     func(ctx context.Context, args json.RawMessage, progress func(string)) (text string, isErr bool)
}

type Envelope struct {
	V    int    `json:"v"`
	Type string `json:"type"`
	ID   string `json:"id,omitempty"`
}

type HelloRequest struct {
	V            int         `json:"v"`
	Type         string      `json:"type"`
	ID           string      `json:"id"`
	MinV         int         `json:"min_v"`
	MaxV         int         `json:"max_v"`
	Client       HelloClient `json:"client"`
	Capabilities []string    `json:"capabilities,omitempty"`
}

type HelloClient struct {
	Name      string `json:"name"`
	Version   string `json:"version"`
	Harness   string `json:"harness,omitempty"`
	SessionID string `json:"session_id,omitempty"`
	PID       int    `json:"pid"`
}

type HelloResponse struct {
	V            int        `json:"v"`
	Type         string     `json:"type"`
	ID           string     `json:"id"`
	SelectedV    int        `json:"selected_v"`
	Server       ServerInfo `json:"server"`
	Capabilities []string   `json:"capabilities,omitempty"`
	Limits       *Limits    `json:"limits,omitempty"`
}

type ServerInfo struct {
	Name         string `json:"name"`
	Version      string `json:"version"`
	PID          int    `json:"pid"`
	Role         string `json:"role"`
	Instructions string `json:"instructions,omitempty"`
}

type Limits struct {
	MaxFrameBytes    int `json:"max_frame_bytes,omitempty"`
	DefaultTimeoutMS int `json:"default_timeout_ms,omitempty"`
}

type HealthPingRequest struct {
	V    int    `json:"v"`
	Type string `json:"type"`
	ID   string `json:"id"`
}

type HealthOKResponse struct {
	V        int    `json:"v"`
	Type     string `json:"type"`
	ID       string `json:"id"`
	OK       bool   `json:"ok"`
	PID      int    `json:"pid"`
	UptimeMS int64  `json:"uptime_ms"`
}

type ToolsListRequest struct {
	V         int    `json:"v"`
	Type      string `json:"type"`
	ID        string `json:"id"`
	CWD       string `json:"cwd,omitempty"`
	SessionID string `json:"session_id,omitempty"`
}

type ToolNamespace struct {
	Name         string   `json:"name"`
	Aliases      []string `json:"aliases,omitempty"`
	Description  string   `json:"description,omitempty"`
	Instructions string   `json:"instructions,omitempty"`
}

type ToolAnnotations struct {
	ReadOnly    *bool `json:"read_only,omitempty"`
	Destructive *bool `json:"destructive,omitempty"`
	Idempotent  *bool `json:"idempotent,omitempty"`
	OpenWorld   *bool `json:"open_world,omitempty"`
}

type ToolDescriptor struct {
	Name             string           `json:"name"`
	Label            string           `json:"label,omitempty"`
	Description      string           `json:"description"`
	InputSchema      map[string]any   `json:"input_schema"`
	OutputSchema     map[string]any   `json:"output_schema,omitempty"`
	Annotations      *ToolAnnotations `json:"annotations,omitempty"`
	Exposure         string           `json:"exposure,omitempty"`
	DefaultActive    *bool            `json:"default_active,omitempty"`
	ExecutionMode    string           `json:"execution_mode,omitempty"`
	PromptSnippet    string           `json:"prompt_snippet,omitempty"`
	PromptGuidelines []string         `json:"prompt_guidelines,omitempty"`
	Meta             map[string]any   `json:"meta,omitempty"`
}

type ToolsListResponse struct {
	V         int              `json:"v"`
	Type      string           `json:"type"`
	ID        string           `json:"id"`
	Namespace ToolNamespace    `json:"namespace"`
	Tools     []ToolDescriptor `json:"tools"`
}

type ToolCallContext struct {
	Harness        string            `json:"harness"`
	SessionID      string            `json:"session_id"`
	CWD            string            `json:"cwd"`
	ToolCallID     string            `json:"tool_call_id,omitempty"`
	ClientPID      *int              `json:"client_pid,omitempty"`
	Env            map[string]string `json:"env,omitempty"`
	DeadlineUnixMS *int64            `json:"deadline_unix_ms,omitempty"`
	StreamProgress *bool             `json:"stream_progress,omitempty"`
}

// ResolvePath resolves path against the call's CWD rather than the daemon's
// process working directory.
func (c ToolCallContext) ResolvePath(path string) string {
	if path == "" {
		return filepath.Clean(c.CWD)
	}
	if filepath.IsAbs(path) {
		return filepath.Clean(path)
	}
	return filepath.Join(c.CWD, path)
}

type callContextKey struct{}

// WithCallContext attaches callCtx to ctx for retrieval by tool handlers.
func WithCallContext(ctx context.Context, callCtx ToolCallContext) context.Context {
	return context.WithValue(ctx, callContextKey{}, callCtx)
}

// CallContextFrom returns the ToolCallContext attached to ctx, if any.
func CallContextFrom(ctx context.Context) (ToolCallContext, bool) {
	callCtx, ok := ctx.Value(callContextKey{}).(ToolCallContext)
	return callCtx, ok
}

type ToolsCallRequest struct {
	V         int             `json:"v"`
	Type      string          `json:"type"`
	ID        string          `json:"id"`
	Name      string          `json:"name"`
	Arguments json.RawMessage `json:"arguments"`
	Context   ToolCallContext `json:"context"`
}

type ContentBlock struct {
	Type     string `json:"type"`
	Text     string `json:"text,omitempty"`
	Data     string `json:"data,omitempty"`
	MIMEType string `json:"mime_type,omitempty"`
}

func (b ContentBlock) MarshalJSON() ([]byte, error) {
	if b.Type == "image" {
		return json.Marshal(struct {
			Type     string `json:"type"`
			Data     string `json:"data"`
			MIMEType string `json:"mime_type"`
		}{
			Type:     "image",
			Data:     b.Data,
			MIMEType: b.MIMEType,
		})
	}
	return json.Marshal(struct {
		Type string `json:"type"`
		Text string `json:"text"`
	}{
		Type: "text",
		Text: b.Text,
	})
}

type ToolsProgressMessage struct {
	V        int            `json:"v"`
	Type     string         `json:"type"`
	ID       string         `json:"id"`
	Seq      int            `json:"seq"`
	Message  string         `json:"message,omitempty"`
	Progress *float64       `json:"progress,omitempty"`
	Total    *float64       `json:"total,omitempty"`
	Content  []ContentBlock `json:"content,omitempty"`
	Details  any            `json:"details,omitempty"`
}

type ToolError struct {
	Code      string         `json:"code"`
	Message   string         `json:"message"`
	Hint      string         `json:"hint,omitempty"`
	Retryable *bool          `json:"retryable,omitempty"`
	Details   map[string]any `json:"details,omitempty"`
}

type Usage struct {
	InputTokens      int     `json:"input_tokens,omitempty"`
	OutputTokens     int     `json:"output_tokens,omitempty"`
	CacheReadTokens  int     `json:"cache_read_tokens,omitempty"`
	CacheWriteTokens int     `json:"cache_write_tokens,omitempty"`
	CostUSD          float64 `json:"cost_usd,omitempty"`
}

type ToolsResultMessage struct {
	V                 int            `json:"v"`
	Type              string         `json:"type"`
	ID                string         `json:"id"`
	IsError           bool           `json:"is_error"`
	Content           []ContentBlock `json:"content"`
	StructuredContent any            `json:"structured_content,omitempty"`
	Details           any            `json:"details,omitempty"`
	Error             *ToolError     `json:"error,omitempty"`
	Terminate         bool           `json:"terminate,omitempty"`
	Usage             *Usage         `json:"usage,omitempty"`
	ElapsedMS         float64        `json:"elapsed_ms"`
}

type ToolsCancelMessage struct {
	V        int    `json:"v"`
	Type     string `json:"type"`
	TargetID string `json:"target_id"`
	Reason   string `json:"reason,omitempty"`
}

type ToolsChangedMessage struct {
	V      int    `json:"v"`
	Type   string `json:"type"`
	Reason string `json:"reason,omitempty"`
}

type ErrorMessage struct {
	V         int            `json:"v"`
	Type      string         `json:"type"`
	ID        string         `json:"id,omitempty"`
	Code      string         `json:"code"`
	Message   string         `json:"message"`
	Retryable *bool          `json:"retryable,omitempty"`
	Details   map[string]any `json:"details,omitempty"`
}

type PointerFile struct {
	V       int    `json:"v"`
	Name    string `json:"name"`
	Socket  string `json:"socket"`
	PID     int    `json:"pid"`
	Version string `json:"version"`
}

type ProgressUpdate struct {
	Message  string
	Progress *float64
	Total    *float64
	Content  []ContentBlock
	Details  any
}

type CallOutcome struct {
	IsError           bool
	Content           []ContentBlock
	StructuredContent any
	Details           any
	Error             *ToolError
	Terminate         bool
	Usage             *Usage
}

// Catalog supplies the tool namespace, descriptors, and invocation dispatch for
// a toolserver.Server.
type Catalog interface {
	Namespace() ToolNamespace
	Descriptors() []ToolDescriptor
	HasTool(name string) bool
	Call(ctx context.Context, name string, args json.RawMessage, callCtx ToolCallContext, progress func(ProgressUpdate)) CallOutcome
}

func validHarness(harness string) bool {
	switch harness {
	case "pi", "claude-code", "cursor-ide", "cursor-cloud", "cursor-cli", "codex":
		return true
	default:
		return false
	}
}

func boolPtr(v bool) *bool {
	return &v
}
