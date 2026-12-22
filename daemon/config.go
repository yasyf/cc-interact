package daemon

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"time"

	"github.com/yasyf/cc-interact/agent"
	"github.com/yasyf/cc-interact/event"
	"github.com/yasyf/cc-interact/store"
	"github.com/yasyf/cc-interact/subject"
	"github.com/yasyf/cc-interact/toolserver"
	"github.com/yasyf/daemonkit"
	"github.com/yasyf/daemonkit/paths"
)

// Spec stamps cc-interact's exact wire schema, frame default, and relaunch
// policy onto the consumer's daemon identity. The launcher and the daemon read
// this same value, so the schema and every trust lane are declared exactly
// once. An unstated Restart becomes RestartAlways — a cc-interact daemon
// launchd never relaunches leaves every hook and CLI cold-starting it — and a
// consumer that states RestartOnFailure keeps it. An unstated Concurrency
// becomes maxSessions: every window's channel dials the daemon while it waits
// for a subject, and daemonkit's default of 8 business sessions lets those dials
// crowd every CLI call out with ErrSessionCapacity.
func Spec(d daemonkit.Daemon) daemonkit.Daemon {
	d.Schemas = []daemonkit.Schema{WireBuild}
	if d.MaxFrame == 0 {
		d.MaxFrame = maxFrameBytes
	}
	if d.Concurrency == 0 {
		d.Concurrency = maxSessions
	}
	if d.Restart == daemonkit.RestartNever {
		d.Restart = daemonkit.RestartAlways
	}
	return d
}

// validateSchemas requires the identity to speak cc-interact's one wire schema
// and nothing else. The protocol is an exact-build hard cut, so a prior era
// listed beside WireBuild would admit a client this build cannot answer. Every
// boundary that takes a daemonkit.Daemon — NewClient, New, Launcher — runs it.
func validateSchemas(d daemonkit.Daemon) error {
	if len(d.Schemas) != 1 || d.Schemas[0] != WireBuild {
		return fmt.Errorf("daemon: schemas %v, want exactly [%q] (build the identity through Spec)", d.Schemas, WireBuild)
	}
	return nil
}

// AppendFunc persists an event then publishes its subject's wakeup — the single
// persist→publish chokepoint. Handlers receive it via HandlerCtx; lifecycle
// hooks receive the *Server (whose Append is this func).
type AppendFunc func(ctx context.Context, e *event.Event) (int64, error)

// ToolCall is the edit-guard's view of a PreToolUse call: the tool name plus its
// raw input. The gate decides; the guard reads only the edited file's path.
type ToolCall struct {
	Name  string
	Input json.RawMessage
}

// GateFunc is the edit-gate verdict the consumer injects. It runs only for a
// resolved subject; allow=false carries a human-readable reason.
type GateFunc func(ctx context.Context, s subject.Subject, tool ToolCall) (allow bool, reason string)

// AgentGateFunc is the stop-gate verdict the consumer injects. agent-stop
// consults it only when the agent's mailbox drained empty; allow=false keeps the
// agent running with reason as its instruction. nil always allows.
type AgentGateFunc func(ctx context.Context, s subject.Subject, info agent.Info) (allow bool, reason string)

// AgentGreetingFunc returns a newly registered agent's identity-bootstrap
// directive, enqueued as its first instruction. Empty enqueues nothing; nil is off.
type AgentGreetingFunc func(info agent.Info) string

// SubscribeFunc returns the event types teed into an agent's mailbox as
// directives (see Config.Subscribe). Evaluated at registration and re-derived
// from the agents table at boot, so it must be pure; the returned types must
// exclude the agent.* lifecycle types, or a teed directive would re-tee itself.
type SubscribeFunc func(s subject.Subject, info agent.Info) []string

// ToolServerConfig configures the daemon's Agent Core Protocol v1 tool server.
// When non-nil on Config, the daemon serves the tools on <tools dir>/<Name>.sock,
// where tools dir is ToolsDir, $AGENT_CORE_TOOLS_DIR, or
// ~/.local/state/agent-core/tools (mode 0700).
type ToolServerConfig struct {
	// Name is the socket basename and default namespace name; defaults to Config.AppName.
	Name string
	// Aliases are optional namespace aliases advertised in tools.list.ok.
	Aliases []string
	// Description summarizes the tool daemon in tools.list.ok.
	Description string
	// Instructions is advertised in hello.ok and tools.list.ok.
	Instructions string
	// DefaultExposure sets ToolDescriptor.Exposure for tools in Tools when non-empty.
	DefaultExposure string
	// ToolsDir overrides $AGENT_CORE_TOOLS_DIR for socket placement.
	ToolsDir string
	// DefaultTimeout bounds a tools.call omitting deadline_unix_ms (default 120s).
	DefaultTimeout time.Duration
	// Tools returns the MCP tool specs and handlers served over the tool socket.
	// Because channel.Tool aliases toolserver.Tool, consumers pass their existing
	// []channel.Tool builders directly with no second tool list. Each handler
	// receives the call's toolserver.ToolCallContext via toolserver.CallContextFrom
	// and must resolve relative paths against context.cwd, never the daemon's cwd.
	Tools func(s *Server) []toolserver.Tool
}

// Config builds a Server. The zero value is not runnable; AppName, Paths,
// Daemon, RuntimeBuild, and ActiveStatuses are the load-bearing inputs.
type Config struct {
	// AppName labels logs and user-facing daemon messages (cc-review: "cc-review").
	AppName string
	// Paths is the state-directory layout (db, http handshake, cursors).
	Paths paths.Paths
	// Daemon is the shared daemonkit identity — label, program, trust lanes —
	// built once through Spec and read by the launcher half too.
	Daemon daemonkit.Daemon
	// RuntimeBuild is the daemon release identity reported by status.
	RuntimeBuild string

	// ActiveStatuses is the subject status set Policy.Active treats as live and
	// resumable across session rotation (cc-review: {"open"}).
	ActiveStatuses []string

	// ScopeResolve canonicalizes the envelope's scope or guard-edit's file
	// directory, returning it unchanged when it has no canonical form. nil is
	// the identity.
	ScopeResolve func(ctx context.Context, raw string) string

	// Gate is the edit-guard verdict (cc-review: block while a review is open).
	// nil allows every edit for a resolved subject.
	Gate GateFunc
	// GateErrorReason is the fail-closed message returned when a subject's status
	// cannot be read (guard-edit blocks rather than silently permit).
	GateErrorReason string
	// GateObserve, when set, records every resolved verdict (a ledger hook).
	GateObserve func(ctx context.Context, s subject.Subject, tool ToolCall, allow bool, reason string)

	// AgentGate is the stop-gate verdict for a child participant, consulted by
	// agent-stop only when the drain found no pending directives. nil always allows.
	AgentGate AgentGateFunc
	// AgentGreeting supplies a newly registered agent's first directive. nil is off.
	AgentGreeting AgentGreetingFunc

	// Subscribe returns the event types teed into an agent's mailbox: each subject
	// event of a subscribed type is enqueued as an OriginEvent directive through
	// Direct (agent-origin events are never teed, to break the handler's self-echo).
	// nil disables the tee and, with it, MuteConsumer muting.
	Subscribe SubscribeFunc
	// MuteConsumer names the stream consumer whose subscribed-type frames are
	// withheld while a subscriber holds presence (a live await park or a mailbox
	// drain within the presence window), so a live handler and its parent do not
	// both surface the same event. Empty mutes nothing; other consumers are never
	// muted, and every event still lands in the log.
	MuteConsumer string
	// WithholdFrame reports whether a logged event no longer reaches any named
	// consumer, such as a message on a watch the consumer's session has since
	// ended. The cursor still advances past a withheld frame, so a stream that
	// resumes from an old cursor delivers only what the consumer still wants.
	// nil withholds nothing.
	WithholdFrame func(subjectID string, e event.Event) bool
	// SingletonSubscriber enforces at most one live subscriber per (subject,
	// agent_type): a newly subscribed agent supersedes every other running
	// same-type subscriber — dropped from the registry and closed with a terminal
	// directive that wakes a parked await so it exits. Last dispatch wins; the
	// registration is never refused, and a restart rebuild keeps the most recent.
	SingletonSubscriber bool
	// OnPresenceChange fires when a named consumer's connectivity to a subject
	// flips. It receives the live Server so it can Append a domain presence event
	// (cc-review: channel.changed). nil disables emission; Attach still runs.
	OnPresenceChange func(ctx context.Context, s *Server, subjectID string, connected bool)
	// PresenceEventType is the event Type the presence change emits; frames of
	// this type are filtered from named consumers. Empty delivers every frame.
	PresenceEventType string
	// PresenceDebounce overrides the SSE default when non-zero.
	PresenceDebounce time.Duration

	// BootReconcile runs once at boot, after the socket binds but before the HTTP
	// plane accepts, so it sees an empty presence registry (cc-review: close out
	// orphaned channel.changed state). nil is a no-op.
	BootReconcile func(ctx context.Context, s *Server) error

	// StoreSchema is the consumer's exact declarative v1 schema extension.
	StoreSchema store.Schema
	// UnsupportedSchema governs the durable store when an existing database fails
	// exact v1 verification. The zero value fails closed, leaving the store on disk
	// (the safe default); store.ArchiveUnsupportedSchema renames the wedged store
	// aside and starts fresh, ending the activation crash-loop a drifted store would
	// otherwise cause. No data is read or migrated.
	UnsupportedSchema store.UnsupportedSchemaPolicy

	// FixedPort pins the HTTP plane to a known port (the Vite dev proxy); 0 binds
	// the last-published port if free, else an ephemeral one.
	FixedPort int

	// BindAddr is the address the HTTP plane binds. Empty means 127.0.0.1, the
	// loopback-only default; "0.0.0.0" exposes the plane to the LAN. A non-loopback
	// bind with no HTTPToken is refused (New returns ErrUnauthenticatedBind), since
	// the plane would otherwise serve every off-host request unauthenticated.
	BindAddr string
	// HTTPToken, when non-empty, requires every non-loopback HTTP request to
	// carry "Authorization: Bearer <token>" (or the ?token= query fallback that
	// browser EventSource needs). Loopback requests always bypass it.
	HTTPToken string
	// OnHTTPStart fires once the HTTP plane is bound and its handshake published;
	// consumers hook mDNS advertising here. The hook must finish cleanup when ctx
	// is cancelled; daemonkit's shutdown deadline bounds worker settlement.
	OnHTTPStart func(ctx context.Context, port int)
	// ExtraHTTPListeners are called once at HTTP start; each listener serves the
	// same auth-guarded handler as the primary bind (e.g. a TLS listener with
	// certs from `tailscale cert`). A factory error fails startup. The loopback
	// token bypass stays per-connection (peer address), and since extra peers may
	// be non-loopback, New refuses extra listeners with no HTTPToken
	// (ErrUnauthenticatedBind).
	ExtraHTTPListeners []func(ctx context.Context) (net.Listener, error)
	// PublicHandler, when set, serves every request no Mux route matches,
	// OUTSIDE the auth guard — the consumer's static SPA shell (index.html,
	// assets, service worker), which a remote browser must be able to fetch
	// before it has any script that could attach the token. Routes mounted on
	// Mux stay auth-guarded; never mount "/" on Mux alongside this.
	PublicHandler http.Handler
	// TrustedPeer, when set, is a third acceptance path beside the loopback
	// bypass and the bearer token: a non-loopback TCP peer whose IP the hook
	// reports as trusted passes without a token, under the same Host and Origin
	// gates as the loopback bypass, so it needs TrustedOrigin to name this
	// daemon's hosts. The IP arrives Unmap()ed, so a
	// v4-in-v6 ::ffff:a.b.c.d compares as its v4 form. With TrustedPeer set,
	// New permits a non-loopback bind and extra listeners without an HTTPToken:
	// every off-host request still passes the hook or the token, so an
	// untrusted peer with no token configured is refused. The hook must be
	// safe for concurrent use: beyond per-request checks, it is re-polled
	// periodically for every live tokenless stream it admitted, and a stream
	// whose peer it stops trusting is closed.
	TrustedPeer func(ip netip.Addr) bool
	// TrustedOrigin widens the Host and Origin gates on the no-token bypasses: a
	// request whose Host or Origin names a non-loopback host the hook approves
	// passes where only localhost or loopback names did. It must approve
	// only hosts this daemon is itself served under (its MagicDNS name, its
	// own tailnet IPs) — never peer names, or a foreign page on a trusted
	// machine could drive the daemon.
	TrustedOrigin func(host string) bool

	// ToolServer, when non-nil, serves the daemon's tools over an Agent Core
	// Protocol v1 Unix domain socket alongside the control and HTTP/SSE planes.
	ToolServer *ToolServerConfig
}
