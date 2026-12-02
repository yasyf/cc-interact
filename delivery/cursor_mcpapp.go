package delivery

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"

	"github.com/yasyf/cc-interact/channel"
)

const (
	// CursorMcpAppSinkName is the Name returned by CursorMcpAppSink.
	CursorMcpAppSinkName = "cursor-mcp-app"

	defaultAppMaxEvents         = 1024
	defaultStateToolName        = "mcp_app_state"
	defaultInteractToolName     = "mcp_app_interact"
	resourceUpdatedNotification = "notifications/resources/updated"
)

// AppEvent is one buffered event exposed in an AppStateSnapshot for MCP App
// read-only polling.
type AppEvent struct {
	SubjectID string          `json:"subject_id"`
	Seq       int64           `json:"seq"`
	Type      string          `json:"type"`
	Payload   json.RawMessage `json:"payload"`
}

// AppStateSnapshot is the JSON payload returned by CursorMcpAppSink.StateTool
// on read-only state polling from an inline Cursor MCP App iframe.
type AppStateSnapshot struct {
	SubjectID   string     `json:"subject_id"`
	Cursor      int64      `json:"cursor"`
	ResourceURI string     `json:"resource_uri,omitempty"`
	Events      []AppEvent `json:"events"`
	State       any        `json:"state,omitempty"`
}

// AppInteraction is one app-initiated tools/call request dispatched from an
// inline MCP App iframe (for example approve, reject, feedback, or submit).
type AppInteraction struct {
	SubjectID string          `json:"subject_id"`
	Type      string          `json:"type"`
	Payload   json.RawMessage `json:"payload,omitempty"`
}

// AppInteractResult is returned by an AppInteractFunc and serialized back to
// the MCP App iframe. PrefillMessage, when set, tells the iframe what text to
// pass to Cursor's ui/message bridge (for example on "Send decisions").
type AppInteractResult struct {
	OK             bool   `json:"ok"`
	Seq            int64  `json:"seq,omitempty"`
	PrefillMessage string `json:"prefill_message,omitempty"`
	Data           any    `json:"data,omitempty"`
}

// CursorMcpAppConfig configures a CursorMcpAppSink.
type CursorMcpAppConfig struct {
	// ResourceURIPrefix prefixes per-subject ui:// resource URIs (for example
	// "ui://cc-present/board/"). A trailing slash is normalized automatically.
	ResourceURIPrefix string
	// ResourceName names the MCP App resource template on resources/templates/list.
	ResourceName string
	// ResourceDesc describes the MCP App resource template.
	ResourceDesc string
	// MaxEvents caps buffered events per subject. Values <= 0 use 1024.
	MaxEvents int
	// StateEnricher, when set, attaches domain state (for example a folded
	// board view) to AppStateSnapshot returned by Snapshot and StateTool.
	StateEnricher func(ctx context.Context, subjectID string, sinceSeq int64) (any, error)
	// Interact handles app-initiated tools/call actions from the MCP App iframe
	// and persists them into the daemon's event log.
	Interact func(ctx context.Context, req AppInteraction) (AppInteractResult, error)
	// OnEvent, when set, runs on every delivered event after buffering.
	OnEvent func(ctx context.Context, ev Event) error
	// Notifier, when set, receives notifications/resources/updated on Deliver.
	// It may also be attached after channel.NewServer via SetNotifier.
	Notifier Notifier
}

type subjectBuffer struct {
	cursor int64
	events []AppEvent
}

// CursorMcpAppSink bridges interactive board/app events into Cursor IDE's
// inline MCP Apps (ui://) model: Deliver buffers subject events for read-only
// polling via StateTool, InteractTool dispatches app-initiated tools/call
// interactions back into the daemon, and ResourceTemplate/ReadResource serve
// text/html;profile=mcp-app bundles.
type CursorMcpAppSink struct {
	prefix        string
	resourceName  string
	resourceDesc  string
	maxEvents     int
	stateEnricher func(ctx context.Context, subjectID string, sinceSeq int64) (any, error)
	interact      func(ctx context.Context, req AppInteraction) (AppInteractResult, error)
	onEvent       func(ctx context.Context, ev Event) error

	mu       sync.RWMutex
	notifier Notifier
	subjects map[string]*subjectBuffer
}

// NewCursorMcpAppSink builds a CursorMcpAppSink from cfg.
func NewCursorMcpAppSink(cfg CursorMcpAppConfig) *CursorMcpAppSink {
	prefix := cfg.ResourceURIPrefix
	if prefix != "" && !strings.HasSuffix(prefix, "/") {
		prefix += "/"
	}
	maxEvents := cfg.MaxEvents
	if maxEvents <= 0 {
		maxEvents = defaultAppMaxEvents
	}
	name := cfg.ResourceName
	if name == "" {
		name = "MCP App"
	}
	return &CursorMcpAppSink{
		prefix:        prefix,
		resourceName:  name,
		resourceDesc:  cfg.ResourceDesc,
		maxEvents:     maxEvents,
		stateEnricher: cfg.StateEnricher,
		interact:      cfg.Interact,
		onEvent:       cfg.OnEvent,
		notifier:      cfg.Notifier,
		subjects:      make(map[string]*subjectBuffer),
	}
}

// Name returns CursorMcpAppSinkName.
func (s *CursorMcpAppSink) Name() string { return CursorMcpAppSinkName }

// SetNotifier binds (or clears) the MCP Notifier used to emit
// notifications/resources/updated after Deliver.
func (s *CursorMcpAppSink) SetNotifier(n Notifier) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.notifier = n
}

// ResourceURI returns the ui:// resource URI for subjectID, or "" when no
// ResourceURIPrefix was configured.
func (s *CursorMcpAppSink) ResourceURI(subjectID string) string {
	if s.prefix == "" {
		return ""
	}
	return s.prefix + subjectID
}

// SubjectFromURI extracts the subject ID from a ui:// URI matching
// ResourceURIPrefix.
func (s *CursorMcpAppSink) SubjectFromURI(uri string) (string, bool) {
	if s.prefix == "" {
		return "", false
	}
	id, ok := strings.CutPrefix(uri, s.prefix)
	if !ok || id == "" {
		return "", false
	}
	return id, true
}

// AppToolMeta returns the _meta map attaching an MCP App UI resource to a
// model-facing tool (for example present_start).
func (s *CursorMcpAppSink) AppToolMeta(subjectID string) map[string]any {
	ui := map[string]any{}
	if uri := s.ResourceURI(subjectID); uri != "" {
		ui["resourceUri"] = uri
	}
	return map[string]any{"ui": ui}
}

// ResourceTemplate returns the parameterized channel.ResourceTemplate for this
// sink's ui:// MCP App bundles.
func (s *CursorMcpAppSink) ResourceTemplate() channel.ResourceTemplate {
	return channel.ResourceTemplate{
		URITemplate: s.prefix + "{subject_id}",
		Name:        s.resourceName,
		Description: s.resourceDesc,
		MimeType:    channel.MCPAppMIMEType,
	}
}

// ReadResource builds a channel.ServerInfo.ReadResource handler that extracts
// the subject ID from uri, calls renderHTML, and returns a text/html;profile=mcp-app
// ResourceContent. URIs outside ResourceURIPrefix return channel.ErrResourceNotFound.
func (s *CursorMcpAppSink) ReadResource(renderHTML func(ctx context.Context, subjectID string) (string, error)) func(ctx context.Context, uri string) (channel.ResourceContent, error) {
	return func(ctx context.Context, uri string) (channel.ResourceContent, error) {
		subjectID, ok := s.SubjectFromURI(uri)
		if !ok {
			return channel.ResourceContent{}, channel.ErrResourceNotFound
		}
		html, err := renderHTML(ctx, subjectID)
		if err != nil {
			return channel.ResourceContent{}, err
		}
		return channel.ResourceContent{
			URI:      uri,
			MimeType: channel.MCPAppMIMEType,
			Text:     html,
		}, nil
	}
}

// Deliver buffers ev for read-only MCP App state polling, runs OnEvent when
// configured, and emits notifications/resources/updated if a Notifier is bound.
func (s *CursorMcpAppSink) Deliver(ctx context.Context, ev Event) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	appEv := AppEvent{
		SubjectID: ev.SubjectID,
		Seq:       ev.Seq,
		Type:      ev.Type,
		Payload:   toRawJSON(ev.Data),
	}

	s.mu.Lock()
	buf := s.subjects[ev.SubjectID]
	if buf == nil {
		buf = &subjectBuffer{}
		s.subjects[ev.SubjectID] = buf
	}
	if ev.Seq == 0 || ev.Seq > buf.cursor {
		if ev.Seq > buf.cursor {
			buf.cursor = ev.Seq
		}
		buf.events = append(buf.events, appEv)
		if len(buf.events) > s.maxEvents {
			buf.events = append([]AppEvent(nil), buf.events[len(buf.events)-s.maxEvents:]...)
		}
	}
	notifier := s.notifier
	s.mu.Unlock()

	if s.onEvent != nil {
		if err := s.onEvent(ctx, ev); err != nil {
			return fmt.Errorf("cursor-mcp-app onEvent: %w", err)
		}
	}
	if notifier != nil {
		if uri := s.ResourceURI(ev.SubjectID); uri != "" {
			if err := notifier.Notify(resourceUpdatedNotification, map[string]any{"uri": uri}); err != nil {
				return fmt.Errorf("cursor-mcp-app notify resource updated: %w", err)
			}
		}
	}
	return nil
}

// Snapshot returns buffered events for subjectID with seq > sinceSeq along with
// the current high-water cursor and optional enriched domain state.
func (s *CursorMcpAppSink) Snapshot(ctx context.Context, subjectID string, sinceSeq int64) (AppStateSnapshot, error) {
	if err := ctx.Err(); err != nil {
		return AppStateSnapshot{}, err
	}
	snap := AppStateSnapshot{
		SubjectID:   subjectID,
		ResourceURI: s.ResourceURI(subjectID),
		Events:      []AppEvent{},
	}

	s.mu.RLock()
	if buf := s.subjects[subjectID]; buf != nil {
		snap.Cursor = buf.cursor
		for _, ev := range buf.events {
			if sinceSeq == 0 || ev.Seq > sinceSeq {
				snap.Events = append(snap.Events, ev)
			}
		}
	}
	s.mu.RUnlock()

	if s.stateEnricher != nil {
		state, err := s.stateEnricher(ctx, subjectID, sinceSeq)
		if err != nil {
			return AppStateSnapshot{}, fmt.Errorf("cursor-mcp-app state enricher: %w", err)
		}
		snap.State = state
	}
	return snap, nil
}

// StateTool builds the read-only MCP tool an inline MCP App polls to fetch
// incremental events and domain state without requiring unsolicited server push.
func (s *CursorMcpAppSink) StateTool(name string) channel.Tool {
	if name == "" {
		name = defaultStateToolName
	}
	return channel.Tool{
		Name:        name,
		Description: "Read-only poll for MCP App events and state since a cursor sequence.",
		InputSchema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"subject_id": map[string]any{
					"type":        "string",
					"description": "Subject identifier to poll.",
				},
				"since_seq": map[string]any{
					"type":        "integer",
					"description": "Return events strictly after this sequence number (0 returns buffered history).",
				},
			},
			"required": []string{"subject_id"},
		},
		Annotations: map[string]any{
			"readOnlyHint": true,
		},
		Meta: map[string]any{
			"ui": map[string]any{
				"visibility": []string{"app", "model"},
			},
		},
		Handler: func(ctx context.Context, args json.RawMessage, _ func(string)) (string, bool) {
			var in struct {
				SubjectID string `json:"subject_id"`
				SinceSeq  int64  `json:"since_seq"`
			}
			if err := json.Unmarshal(args, &in); err != nil {
				return fmt.Sprintf("%s: bad arguments: %v", name, err), true
			}
			if in.SubjectID == "" {
				return name + ": subject_id is required", true
			}
			snap, err := s.Snapshot(ctx, in.SubjectID, in.SinceSeq)
			if err != nil {
				return fmt.Sprintf("%s: %v", name, err), true
			}
			b, err := json.Marshal(snap)
			if err != nil {
				return fmt.Sprintf("%s: encode snapshot: %v", name, err), true
			}
			return string(b), false
		},
	}
}

// Interact dispatches one app interaction to CursorMcpAppConfig.Interact.
func (s *CursorMcpAppSink) Interact(ctx context.Context, req AppInteraction) (AppInteractResult, error) {
	if s.interact == nil {
		return AppInteractResult{}, ErrInteractNotConfigured
	}
	if req.SubjectID == "" {
		return AppInteractResult{}, errors.New("cursor-mcp-app: subject_id is required")
	}
	if req.Type == "" {
		return AppInteractResult{}, errors.New("cursor-mcp-app: type is required")
	}
	return s.interact(ctx, req)
}

// InteractTool builds the app-only MCP tool (ui.visibility: ["app"]) that
// receives human interactions from an inline MCP App iframe and forwards them
// to CursorMcpAppConfig.Interact.
func (s *CursorMcpAppSink) InteractTool(name string) channel.Tool {
	if name == "" {
		name = defaultInteractToolName
	}
	return channel.Tool{
		Name:        name,
		Description: "Record a human interaction from the inline MCP App into the subject event log.",
		InputSchema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"subject_id": map[string]any{
					"type":        "string",
					"description": "Subject identifier receiving the interaction.",
				},
				"type": map[string]any{
					"type":        "string",
					"description": "Interaction event type (for example verdict, feedback, submit).",
				},
				"payload": map[string]any{
					"description": "Optional structured JSON payload for the interaction.",
				},
			},
			"required": []string{"subject_id", "type"},
		},
		Meta: map[string]any{
			"ui": map[string]any{
				"visibility": []string{"app"},
			},
		},
		Handler: func(ctx context.Context, args json.RawMessage, _ func(string)) (string, bool) {
			var req AppInteraction
			if err := json.Unmarshal(args, &req); err != nil {
				return fmt.Sprintf("%s: bad arguments: %v", name, err), true
			}
			res, err := s.Interact(ctx, req)
			if err != nil {
				return fmt.Sprintf("%s: %v", name, err), true
			}
			b, err := json.Marshal(res)
			if err != nil {
				return fmt.Sprintf("%s: encode result: %v", name, err), true
			}
			return string(b), false
		},
	}
}

func toRawJSON(data string) json.RawMessage {
	if json.Valid([]byte(data)) {
		return json.RawMessage(data)
	}
	b, _ := json.Marshal(data)
	return b
}

// ErrInteractNotConfigured is returned if a caller invokes Interact directly
// without configuring CursorMcpAppConfig.Interact.
var ErrInteractNotConfigured = errors.New("cursor-mcp-app: interaction handler is not configured")
