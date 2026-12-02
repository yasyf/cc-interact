package cmd

import (
	"context"

	"github.com/spf13/cobra"

	"github.com/yasyf/cc-interact/channel"
	"github.com/yasyf/cc-interact/delivery"
	"github.com/yasyf/cc-interact/event"
	"github.com/yasyf/cc-interact/mcpstdio"
)

// MCPStdioSetup holds the tools, MCP App resources, instructions, and optional
// delivery sink constructed for one mcp-stdio session.
type MCPStdioSetup struct {
	Tools             []channel.Tool
	Resources         []channel.Resource
	ResourceTemplates []channel.ResourceTemplate
	ReadResource      func(ctx context.Context, uri string) (channel.ResourceContent, error)
	Instructions      string
	Sink              delivery.DeliverySink
	ExcludeOrigin     event.Origin
	StreamFilter      func(eventType string) bool
}

// MCPStdioConfig customizes MCPStdioCmd. The zero value registers a clean
// "mcp-stdio" command exposing d.ChannelTools without Claude Code channel
// capabilities or headersHelper.
type MCPStdioConfig struct {
	// Use overrides the cobra subcommand name (default "mcp-stdio").
	Use string
	// Short overrides the short help description.
	Short string
	// Hidden hides the subcommand from top-level help when true.
	Hidden bool
	// Consumer overrides the SSE stream consumer name when a Sink is attached
	// (default mcpstdio.DefaultConsumer).
	Consumer string
	// SessionEnvVars lists consumer-specific session env vars checked ahead of
	// $CLAUDE_CODE_SESSION_ID and $CURSOR_AGENT_SOCKET.
	SessionEnvVars []string
	// Setup builds domain tools, ui:// MCP App resources, and an optional
	// DeliverySink using the resolved session, scope, and shared DaemonCaller.
	// When nil, d.ChannelTools is used.
	Setup func(ctx context.Context, caller *mcpstdio.DaemonCaller, session, scope string) (MCPStdioSetup, error)
}

// MCPStdioCmd builds the reusable stdio MCP command for Cursor (IDE,
// cursor-agent, and Cloud Agents). It resolves session and workspace scope
// without headersHelper or ~/.claude/sessions PID lookups, omits Claude Code's
// experimental channel capability, and optionally bridges subject events into
// a DeliverySink (such as CursorMcpAppSink or CursorCloudSteerSink).
func MCPStdioCmd(d Deps, cfg MCPStdioConfig) *cobra.Command {
	var (
		session string
		cwd     string
	)
	use := cfg.Use
	if use == "" {
		use = "mcp-stdio"
	}
	short := cfg.Short
	if short == "" {
		short = "Run the stdio MCP server (Cursor-compatible)"
	}
	command := &cobra.Command{
		Use:    use,
		Short:  short,
		Hidden: cfg.Hidden,
		Args:   cobra.NoArgs,
		RunE: func(c *cobra.Command, _ []string) error {
			ctx := c.Context()
			resolvedSession := mcpstdio.ResolveSession(ctx, session, cfg.SessionEnvVars...)
			resolvedScope := mcpstdio.ResolveScope(cwd)
			var pid int
			if d.ClaudePID != nil {
				pid = d.ClaudePID()
			}
			caller := mcpstdio.NewDaemonCaller(mcpstdio.CallerConfig{
				NewClient:     d.NewClient,
				EnsureCurrent: d.EnsureCurrent,
				Session:       resolvedSession,
				Scope:         resolvedScope,
				PID:           pid,
			})
			var setup MCPStdioSetup
			switch {
			case cfg.Setup != nil:
				var err error
				setup, err = cfg.Setup(ctx, caller, resolvedSession, resolvedScope)
				if err != nil {
					return err
				}
			case d.ChannelTools != nil:
				tools, _, instructions, err := d.ChannelTools(ctx, resolvedSession, resolvedScope)
				if err != nil {
					return err
				}
				setup.Tools = tools
				setup.Instructions = instructions
			}
			bridge, err := mcpstdio.NewBridge(ctx, mcpstdio.Config{
				Name:              c.Root().Name(),
				Version:           d.Version,
				Instructions:      setup.Instructions,
				Session:           resolvedSession,
				Scope:             resolvedScope,
				PID:               pid,
				Paths:             d.Paths,
				Consumer:          cfg.Consumer,
				Caller:            caller,
				Tools:             setup.Tools,
				Resources:         setup.Resources,
				ResourceTemplates: setup.ResourceTemplates,
				ReadResource:      setup.ReadResource,
				Sink:              setup.Sink,
				ExcludeOrigin:     setup.ExcludeOrigin,
				StreamFilter:      setup.StreamFilter,
				ResumesLive:       d.ChannelResumesLive,
				WindowAlive:       d.WindowAlive,
			})
			if err != nil {
				return err
			}
			return bridge.Serve(ctx, c.InOrStdin(), c.OutOrStdout())
		},
	}
	command.Flags().StringVar(&session, "session", "", "session id (defaults to consumer env, $CLAUDE_CODE_SESSION_ID, or $CURSOR_AGENT_SOCKET)")
	command.Flags().StringVar(&cwd, "cwd", "", "working directory (defaults to $CURSOR_PROJECT_DIR, $CLAUDE_PROJECT_DIR, or current directory)")
	return command
}
