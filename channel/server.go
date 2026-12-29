// Package channel is cc-interact's opt-in stdio MCP server: a generic JSON-RPC
// loop that advertises a set of tools, dispatches tools/call to their handlers,
// and pushes server-initiated notifications down the same stdio pipe. A consumer
// wires StreamEvents' notify through (*Server).Notify to turn a subject's event
// log into live channel notifications while the loop answers tool calls.
package channel

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"sync"
	"sync/atomic"
	"syscall"
)

// mcpProtocolVersion is the MCP version advertised when the client omits one.
const mcpProtocolVersion = "2025-06-18"

// MCPAppMIMEType is the MIME type for inline MCP App HTML resources served over
// ui:// URIs (for example in Cursor IDE).
const MCPAppMIMEType = "text/html;profile=mcp-app"

// ErrResourceNotFound indicates a resources/read URI does not match any
// resource the server serves.
var ErrResourceNotFound = errors.New("resource not found")

// Tool is one MCP tool: its advertised name, description, and JSON input schema,
// plus the handler that runs on tools/call. The handler returns the result text
// and whether it is an error; the server maps that to the MCP content/isError
// result shape. progress reports incremental progress: when the request carried a
// _meta.progressToken, each call pushes a notifications/progress frame; otherwise
// it is a no-op, so a handler may call progress unconditionally (it is never nil).
// Annotations, when set, is listed as the tool's annotations on tools/list (for
// example readOnlyHint: true for read-only MCP App state polling).
// Meta, when set, is listed as the tool's _meta on tools/list, such as
// anthropic/alwaysLoad to keep the tool out from behind Claude Code's tool search
// or ui.resourceUri / ui.visibility for MCP Apps.
type Tool struct {
	Name        string
	Description string
	InputSchema map[string]any
	Annotations map[string]any
	Meta        map[string]any
	Handler     func(ctx context.Context, args json.RawMessage, progress func(string)) (text string, isErr bool)
}

// ResourceContent is one item returned in a resources/read response.
type ResourceContent struct {
	URI      string
	MimeType string
	Text     string
	Meta     map[string]any
}

// Resource is one concrete MCP resource advertised by resources/list and served
// by resources/read.
type Resource struct {
	URI         string
	Name        string
	Description string
	MimeType    string
	Meta        map[string]any
	Read        func(ctx context.Context, uri string) (ResourceContent, error)
}

// ResourceTemplate is one parameterized MCP resource advertised by
// resources/templates/list (for example ui://cc-present/board/{subject_id}).
type ResourceTemplate struct {
	URITemplate string
	Name        string
	Description string
	MimeType    string
	Meta        map[string]any
}

// ServerInfo carries the initialize handshake fields: the serverInfo name and
// version, plus optional top-level instructions folded into the client's prompt.
// Resumed marks a server taking over a session another process already
// initialized: Serve opens by announcing notifications/tools/list_changed, so
// the client lists this server's tools instead of keeping the old process's.
// OmitChannelCapability omits experimental.claude/channel from initialize
// capabilities for plain stdio MCP servers (such as Cursor mcp-stdio).
// Resources, ResourceTemplates, and ReadResource enable the MCP resources
// surface (resources/list, resources/templates/list, resources/read) for
// serving ui:// MCP Apps and other resources.
type ServerInfo struct {
	Name                  string
	Version               string
	Instructions          string
	Resumed               bool
	OmitChannelCapability bool
	Resources             []Resource
	ResourceTemplates     []ResourceTemplate
	ReadResource          func(ctx context.Context, uri string) (ResourceContent, error)
}

type rpcMessage struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method,omitempty"`
	Params  json.RawMessage `json:"params,omitempty"`
}

// Server is a running stdio MCP server: the initialize/tools.list/tools.call
// loop plus a synchronized writer the consumer pushes notifications through. The
// output writer is bound by Serve, so Notify must be called once Serve has run.
type Server struct {
	info      ServerInfo
	tools     map[string]Tool
	list      []Tool
	resources map[string]Resource

	mu   sync.Mutex
	out  io.Writer
	work sync.WaitGroup
}

// NewServer builds a Server advertising tools. tools/list preserves the given
// order; tools/call dispatches by Name.
func NewServer(info ServerInfo, tools []Tool) *Server {
	m := make(map[string]Tool, len(tools))
	for _, t := range tools {
		m[t.Name] = t
	}
	rm := make(map[string]Resource, len(info.Resources))
	for _, r := range info.Resources {
		rm[r.URI] = r
	}
	return &Server{info: info, tools: m, list: tools, resources: rm}
}

// Serve runs the JSON-RPC loop over in, writing replies and notifications to
// out, until in reaches EOF or errors. It answers initialize, tools/list,
// tools/call, ping, and (when configured) resources/list,
// resources/templates/list, and resources/read; client notifications (messages
// without an id) are ignored, and any other method returns method-not-found.
// Each tools/call and resources/read runs in its own goroutine so a blocking
// handler never freezes the loop's other replies or the consumer's
// notifications — the synchronized writer serializes them. Serve waits for
// every dispatched handler before returning, so no goroutine writes to out
// after Serve has returned.
func (s *Server) Serve(ctx context.Context, in io.Reader, out io.Writer) error {
	s.mu.Lock()
	s.out = out
	s.mu.Unlock()
	defer s.work.Wait()
	if s.info.Resumed {
		if err := s.Notify("notifications/tools/list_changed", map[string]any{}); err != nil {
			return err
		}
	}

	sc := bufio.NewScanner(in)
	sc.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	for sc.Scan() {
		line := sc.Bytes()
		if len(line) == 0 {
			continue
		}
		var msg rpcMessage
		if err := json.Unmarshal(line, &msg); err != nil {
			continue
		}
		if len(msg.ID) == 0 {
			continue // notification from the client; nothing to answer
		}
		switch msg.Method {
		case "initialize":
			caps := map[string]any{"tools": map[string]any{"listChanged": true}}
			if !s.info.OmitChannelCapability {
				caps["experimental"] = map[string]any{"claude/channel": map[string]any{}}
			}
			if s.hasResources() {
				caps["resources"] = map[string]any{}
			}
			res := map[string]any{
				"protocolVersion": mcpProtocolVersion,
				"capabilities":    caps,
				"serverInfo":      map[string]any{"name": s.info.Name, "version": s.info.Version},
			}
			if s.info.Instructions != "" {
				res["instructions"] = s.info.Instructions
			}
			s.reply(msg.ID, res)
		case "tools/list":
			s.reply(msg.ID, map[string]any{"tools": s.toolSchemas()})
		case "tools/call":
			id, params := msg.ID, msg.Params
			s.work.Add(1)
			go func() {
				defer s.work.Done()
				s.reply(id, s.handleToolCall(ctx, params))
			}()
		case "resources/list":
			if !s.hasResources() {
				s.replyError(msg.ID, -32601, "method not found: "+msg.Method)
				continue
			}
			s.reply(msg.ID, map[string]any{"resources": s.resourceSchemas()})
		case "resources/templates/list":
			if !s.hasResources() {
				s.replyError(msg.ID, -32601, "method not found: "+msg.Method)
				continue
			}
			s.reply(msg.ID, map[string]any{"resourceTemplates": s.resourceTemplateSchemas()})
		case "resources/read":
			if !s.hasResources() {
				s.replyError(msg.ID, -32601, "method not found: "+msg.Method)
				continue
			}
			id, params := msg.ID, msg.Params
			s.work.Add(1)
			go func() {
				defer s.work.Done()
				s.handleResourceRead(ctx, id, params)
			}()
		case "ping":
			s.reply(msg.ID, map[string]any{})
		default:
			s.replyError(msg.ID, -32601, "method not found: "+msg.Method)
		}
	}
	return sc.Err()
}

// Notify writes a server-initiated JSON-RPC notification (no id) down the stdio
// pipe. StreamEvents wires its notify callback through this so each event in a
// subject's log becomes a live channel notification. The write error propagates
// so the consumer's cursor does not advance past an undelivered event.
func (s *Server) Notify(method string, params any) error {
	return s.write(map[string]any{"jsonrpc": "2.0", "method": method, "params": params})
}

// Exec replaces this process with path run as argv, on the same stdio and
// environment, holding the writer so no frame is cut short. It returns only
// when the exec fails.
func (s *Server) Exec(path string, argv []string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return syscall.Exec(path, argv, os.Environ())
}

func (s *Server) hasResources() bool {
	return len(s.info.Resources) > 0 || len(s.info.ResourceTemplates) > 0 || s.info.ReadResource != nil
}

func (s *Server) toolSchemas() []any {
	out := make([]any, 0, len(s.list))
	for _, t := range s.list {
		schema := map[string]any{
			"name":        t.Name,
			"description": t.Description,
			"inputSchema": t.InputSchema,
		}
		if t.Annotations != nil {
			schema["annotations"] = t.Annotations
		}
		if t.Meta != nil {
			schema["_meta"] = t.Meta
		}
		out = append(out, schema)
	}
	return out
}

func (s *Server) resourceSchemas() []any {
	out := make([]any, 0, len(s.info.Resources))
	for _, r := range s.info.Resources {
		schema := map[string]any{
			"uri":  r.URI,
			"name": r.Name,
		}
		if r.Description != "" {
			schema["description"] = r.Description
		}
		if r.MimeType != "" {
			schema["mimeType"] = r.MimeType
		}
		if r.Meta != nil {
			schema["_meta"] = r.Meta
		}
		out = append(out, schema)
	}
	return out
}

func (s *Server) resourceTemplateSchemas() []any {
	out := make([]any, 0, len(s.info.ResourceTemplates))
	for _, rt := range s.info.ResourceTemplates {
		schema := map[string]any{
			"uriTemplate": rt.URITemplate,
			"name":        rt.Name,
		}
		if rt.Description != "" {
			schema["description"] = rt.Description
		}
		if rt.MimeType != "" {
			schema["mimeType"] = rt.MimeType
		}
		if rt.Meta != nil {
			schema["_meta"] = rt.Meta
		}
		out = append(out, schema)
	}
	return out
}

func (s *Server) handleResourceRead(ctx context.Context, id json.RawMessage, params json.RawMessage) {
	var req struct {
		URI string `json:"uri"`
	}
	if err := json.Unmarshal(params, &req); err != nil || req.URI == "" {
		s.replyError(id, -32602, "invalid params: uri is required")
		return
	}
	var (
		content ResourceContent
		err     error
	)
	if r, ok := s.resources[req.URI]; ok && r.Read != nil {
		content, err = r.Read(ctx, req.URI)
	} else if s.info.ReadResource != nil {
		content, err = s.info.ReadResource(ctx, req.URI)
	} else {
		err = ErrResourceNotFound
	}
	if err != nil {
		if errors.Is(err, ErrResourceNotFound) {
			s.replyError(id, -32002, "resource not found: "+req.URI)
			return
		}
		s.replyError(id, -32603, err.Error())
		return
	}
	if content.URI == "" {
		content.URI = req.URI
	}
	item := map[string]any{
		"uri":  content.URI,
		"text": content.Text,
	}
	if content.MimeType != "" {
		item["mimeType"] = content.MimeType
	}
	if content.Meta != nil {
		item["_meta"] = content.Meta
	}
	s.reply(id, map[string]any{"contents": []any{item}})
}

func (s *Server) handleToolCall(ctx context.Context, params json.RawMessage) map[string]any {
	var call struct {
		Name      string          `json:"name"`
		Arguments json.RawMessage `json:"arguments"`
		Meta      struct {
			ProgressToken json.RawMessage `json:"progressToken"`
		} `json:"_meta"`
	}
	if err := json.Unmarshal(params, &call); err != nil {
		return toolError("bad tool arguments: " + err.Error())
	}
	if len(call.Arguments) == 0 {
		call.Arguments = json.RawMessage("{}")
	}
	tool, ok := s.tools[call.Name]
	if !ok {
		return toolError("unknown tool: " + call.Name)
	}
	text, isErr := tool.Handler(ctx, call.Arguments, s.progressFunc(call.Meta.ProgressToken))
	if isErr {
		return toolError(text)
	}
	return toolOK(text)
}

func (s *Server) progressFunc(token json.RawMessage) func(string) {
	if len(token) == 0 || string(token) == "null" {
		return func(string) {}
	}
	var n atomic.Int64
	return func(msg string) {
		_ = s.Notify("notifications/progress", map[string]any{
			"progressToken": token,
			"progress":      n.Add(1),
			"message":       msg,
		})
	}
}

func (s *Server) reply(id json.RawMessage, result any) {
	_ = s.write(map[string]any{"jsonrpc": "2.0", "id": id, "result": result})
}

func (s *Server) replyError(id json.RawMessage, code int, message string) {
	_ = s.write(map[string]any{"jsonrpc": "2.0", "id": id, "error": map[string]any{"code": code, "message": message}})
}

func (s *Server) write(v any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.out == nil {
		return errors.New("channel server is not serving")
	}
	if _, err := s.out.Write(b); err != nil {
		return err
	}
	_, err = s.out.Write([]byte("\n"))
	return err
}

func toolOK(text string) map[string]any {
	return map[string]any{"content": []any{map[string]any{"type": "text", "text": text}}}
}

func toolError(msg string) map[string]any {
	return map[string]any{"isError": true, "content": []any{map[string]any{"type": "text", "text": msg}}}
}
