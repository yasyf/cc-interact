// Package mcpstdio provides a reusable stdio MCP bridge for cc-interact daemons
// running on Cursor (IDE, cursor-agent, and Cloud Agents) without headersHelper
// or Claude Code channel notifications.
package mcpstdio

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/yasyf/cc-interact/channel"
	"github.com/yasyf/cc-interact/consume"
	"github.com/yasyf/cc-interact/daemon"
	"github.com/yasyf/cc-interact/delivery"
	"github.com/yasyf/cc-interact/event"
	"github.com/yasyf/daemonkit/paths"
)

const (
	// DefaultConsumer is the default SSE stream consumer name used when
	// Bridge attaches a DeliverySink.
	DefaultConsumer = "mcp-stdio"

	headRetryDelay = time.Second
)

// OpToolSpec defines a channel.Tool backed by one daemon control op.
type OpToolSpec struct {
	Name        string
	Description string
	InputSchema map[string]any
	Annotations map[string]any
	Meta        map[string]any
	Op          daemon.Op
	// FormatReply, when non-nil, formats a successful daemon.Reply into tool
	// output text. When nil, string(reply.Body) is returned.
	FormatReply func(reply daemon.Reply) (string, error)
}

// CallerConfig configures a DaemonCaller.
type CallerConfig struct {
	NewClient     func(context.Context) (*daemon.Client, error)
	EnsureCurrent func(context.Context) error
	Session       string
	Scope         string
	PID           int
}

// DaemonCaller dispatches daemon control ops from a stdio MCP server using
// resolved session and workspace scope — eliminating Claude Code's
// headersHelper and ~/.claude/sessions PID lookups. It reuses one daemon client
// identity across concurrent tool calls.
type DaemonCaller struct {
	newClient     func(context.Context) (*daemon.Client, error)
	ensureCurrent func(context.Context) error
	session       string
	scope         string
	pid           int

	mu       sync.Mutex
	identity *daemon.Client
}

// NewDaemonCaller builds a DaemonCaller from cfg.
func NewDaemonCaller(cfg CallerConfig) *DaemonCaller {
	return &DaemonCaller{
		newClient:     cfg.NewClient,
		ensureCurrent: cfg.EnsureCurrent,
		session:       cfg.Session,
		scope:         cfg.Scope,
		pid:           cfg.PID,
	}
}

// Session returns the caller's resolved session identifier.
func (c *DaemonCaller) Session() string { return c.session }

// Scope returns the caller's resolved workspace scope.
func (c *DaemonCaller) Scope() string { return c.scope }

// open opens a fresh business lane, reusing one built daemon identity across calls.
func (c *DaemonCaller) open(ctx context.Context) (*daemon.Client, error) {
	if c.newClient == nil {
		return nil, errors.New("mcpstdio: NewClient is not configured")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.identity != nil {
		return c.identity.Reopen(), nil
	}
	client, err := c.newClient(ctx)
	if err != nil {
		return nil, err
	}
	c.identity = client
	return client, nil
}

// Call invokes op on the daemon with body and the caller's session/scope.
func (c *DaemonCaller) Call(ctx context.Context, op daemon.Op, body json.RawMessage) (daemon.Reply, error) {
	if c.ensureCurrent != nil {
		if err := c.ensureCurrent(ctx); err != nil {
			return daemon.Reply{}, fmt.Errorf("ensure daemon: %w", err)
		}
	}
	client, err := c.open(ctx)
	if err != nil {
		return daemon.Reply{}, err
	}
	defer func() { _ = client.Close() }()
	return client.Do(ctx, daemon.Envelope{
		Op:        op,
		Session:   c.session,
		ClaudePID: c.pid,
		Scope:     c.scope,
		Body:      body,
	})
}

// Resolve queries OpResolve for the caller's session and scope and returns the
// active subject ID and HTTP port (empty subjectID when none exists yet).
func (c *DaemonCaller) Resolve(ctx context.Context, consumer string) (subjectID string, port int, err error) {
	client, err := c.open(ctx)
	if err != nil {
		return "", 0, err
	}
	defer func() { _ = client.Close() }()
	reply, err := client.Do(ctx, daemon.Envelope{
		Op:        daemon.OpResolve,
		Session:   c.session,
		ClaudePID: c.pid,
		Scope:     c.scope,
		Consumer:  consumer,
	})
	if err != nil {
		return "", 0, err
	}
	if !reply.OK {
		return "", 0, errors.New(reply.Error)
	}
	return reply.SubjectID, reply.HTTPPort, nil
}

// OpTool turns one daemon control op into a channel.Tool backed by this caller.
func (c *DaemonCaller) OpTool(spec OpToolSpec) channel.Tool {
	return channel.Tool{
		Name:        spec.Name,
		Description: spec.Description,
		InputSchema: spec.InputSchema,
		Annotations: spec.Annotations,
		Meta:        spec.Meta,
		Handler: func(ctx context.Context, args json.RawMessage, _ func(string)) (string, bool) {
			reply, err := c.Call(ctx, spec.Op, args)
			if err != nil {
				return fmt.Sprintf("%s failed: %v", spec.Name, err), true
			}
			if !reply.OK {
				return reply.Error, true
			}
			if spec.FormatReply != nil {
				text, err := spec.FormatReply(reply)
				if err != nil {
					return fmt.Sprintf("%s format reply: %v", spec.Name, err), true
				}
				return text, false
			}
			return string(reply.Body), false
		},
	}
}

// Config configures a reusable stdio MCP Bridge.
type Config struct {
	Name           string
	Version        string
	Instructions   string
	Session        string
	SessionEnvVars []string
	Scope          string
	PID            int
	Paths          paths.Paths
	Consumer       string
	NewClient      func(context.Context) (*daemon.Client, error)
	EnsureCurrent  func(context.Context) error
	// Caller, when non-nil, is reused by the bridge instead of creating a new
	// DaemonCaller so tool calls and the stream resolver share one daemon identity.
	Caller            *DaemonCaller
	Tools             []channel.Tool
	Resources         []channel.Resource
	ResourceTemplates []channel.ResourceTemplate
	ReadResource      func(ctx context.Context, uri string) (channel.ResourceContent, error)
	// Sink, when non-nil, streams subject events from the daemon's /events SSE
	// plane into Sink for the lifetime of Serve (for example
	// delivery.CursorMcpAppSink or delivery.CursorCloudSteerSink).
	Sink          delivery.DeliverySink
	ExcludeOrigin event.Origin
	StreamFilter  func(eventType string) bool
	ResumesLive   bool
	WindowAlive   func(pid int) bool
}

// Bridge runs a Cursor-compatible stdio MCP server (no Claude Code channel
// capability, no headersHelper) alongside an optional DeliverySink stream.
type Bridge struct {
	caller        *DaemonCaller
	server        *channel.Server
	paths         paths.Paths
	consumer      string
	sink          delivery.DeliverySink
	excludeOrigin event.Origin
	streamFilter  func(eventType string) bool
	resumesLive   bool
	windowAlive   func(pid int) bool
}

// ResolveScope returns the workspace scope in priority order: explicit cwd,
// $CURSOR_PROJECT_DIR, $CLAUDE_PROJECT_DIR, and os.Getwd().
func ResolveScope(cwd string) string {
	return resolveScope(cwd, os.Getenv, os.Getwd)
}

func resolveScope(cwd string, getenv func(string) string, getwd func() (string, error)) string {
	if s := strings.TrimSpace(cwd); s != "" {
		return s
	}
	if s := strings.TrimSpace(getenv(delivery.PiProjectDirEnv)); s != "" {
		return s
	}
	if s := strings.TrimSpace(getenv("CURSOR_PROJECT_DIR")); s != "" {
		return s
	}
	if s := strings.TrimSpace(getenv("CLAUDE_PROJECT_DIR")); s != "" {
		return s
	}
	d, _ := getwd()
	return d
}

// ResolveSession resolves a session identifier from flagSession, consumer
// envNames, $CLAUDE_CODE_SESSION_ID, or $CURSOR_AGENT_SOCKET.
func ResolveSession(ctx context.Context, flagSession string, envNames ...string) string {
	return delivery.ResolveSessionID(ctx, flagSession, envNames...)
}

// NewBridge resolves session and workspace scope and builds a Bridge ready to
// serve MCP over stdio.
func NewBridge(ctx context.Context, cfg Config) (*Bridge, error) {
	if strings.TrimSpace(cfg.Name) == "" {
		return nil, errors.New("mcpstdio: server Name is required")
	}
	consumer := cfg.Consumer
	if consumer == "" {
		consumer = DefaultConsumer
	}
	caller := cfg.Caller
	if caller == nil {
		session := ResolveSession(ctx, cfg.Session, cfg.SessionEnvVars...)
		scope := ResolveScope(cfg.Scope)
		caller = NewDaemonCaller(CallerConfig{
			NewClient:     cfg.NewClient,
			EnsureCurrent: cfg.EnsureCurrent,
			Session:       session,
			Scope:         scope,
			PID:           cfg.PID,
		})
	}
	srv := channel.NewServer(channel.ServerInfo{
		Name:                  cfg.Name,
		Version:               cfg.Version,
		Instructions:          cfg.Instructions,
		OmitChannelCapability: true,
		Resources:             cfg.Resources,
		ResourceTemplates:     cfg.ResourceTemplates,
		ReadResource:          cfg.ReadResource,
	}, cfg.Tools)
	return &Bridge{
		caller:        caller,
		server:        srv,
		paths:         cfg.Paths,
		consumer:      consumer,
		sink:          cfg.Sink,
		excludeOrigin: cfg.ExcludeOrigin,
		streamFilter:  cfg.StreamFilter,
		resumesLive:   cfg.ResumesLive,
		windowAlive:   cfg.WindowAlive,
	}, nil
}

// Caller returns the bridge's DaemonCaller bound to the resolved session and scope.
func (b *Bridge) Caller() *DaemonCaller { return b.caller }

// Server returns the underlying stdio MCP server.
func (b *Bridge) Server() *channel.Server { return b.server }

// Serve runs the stdio MCP JSON-RPC loop over in/out and, when a DeliverySink
// and daemon client are configured, streams subject events into the sink in
// parallel until Serve exits on stdin EOF or error.
func (b *Bridge) Serve(ctx context.Context, in io.Reader, out io.Writer) error {
	if b.sink == nil || b.caller.newClient == nil {
		return b.server.Serve(ctx, in, out)
	}
	streamCtx, cancelStream := context.WithCancel(ctx)
	defer cancelStream()

	streamDone := make(chan error, 1)
	go func() {
		streamDone <- b.streamLoop(streamCtx)
	}()

	err := b.server.Serve(ctx, in, out)
	cancelStream()
	<-streamDone
	return err
}

func (b *Bridge) streamLoop(ctx context.Context) error {
	for {
		subjectID, port := b.waitForSubject(ctx)
		if subjectID == "" {
			return nil
		}
		if b.resumesLive {
			head, err := consume.StreamHead(ctx, port, subjectID, b.excludeOrigin)
			if err != nil {
				select {
				case <-ctx.Done():
					return nil
				case <-time.After(headRetryDelay):
				}
				continue
			}
			if err := consume.RaiseCursor(b.paths, subjectID, b.consumer, head); err != nil {
				return err
			}
		}
		src := consume.StreamSource{
			Port:          port,
			SubjectID:     subjectID,
			Consumer:      b.consumer,
			ClaudePID:     b.caller.pid,
			ExcludeOrigin: b.excludeOrigin,
			Paths:         b.paths,
			WindowAlive:   b.windowAlive,
			Refresh: func(ctx context.Context) (int, error) {
				_, p, err := b.caller.Resolve(ctx, b.consumer)
				return p, err
			},
		}
		err := delivery.StreamToSink(ctx, src, b.sink, delivery.StreamOptions{
			Filter: b.streamFilter,
		})
		if !errors.Is(err, channel.ErrWindowMoved) {
			return err
		}
	}
}

func (b *Bridge) waitForSubject(ctx context.Context) (string, int) {
	delay := time.Second
	for {
		if ctx.Err() != nil {
			return "", 0
		}
		subjectID, port, err := b.caller.Resolve(ctx, b.consumer)
		if err == nil && subjectID != "" {
			return subjectID, port
		}
		select {
		case <-ctx.Done():
			return "", 0
		case <-time.After(delay):
		}
		delay = min(2*delay, daemon.ResolvePollCeiling)
	}
}
